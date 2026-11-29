// Package middleware limits the requests of an http.Handler with a
// ratelimit.Limiter. It has the transport-native shape
// func(http.Handler) http.Handler and serves Connect too: a Connect procedure
// is a request path ("/pkg.v1.Service/Method").
//
// Order: put the limit outside authentication when the subject is the client
// address (floods are rejected before any work), inside it when the subject
// is the user (WithSubject reads the context authentication filled). With the
// http2 module's middleware imported as httpmw:
//
//	h := httpmw.Recover(logger)(limit(auth(mux)))  // per client address
//	h := httpmw.Recover(logger)(auth(limit(mux)))  // per user
//
// The probes of an http2.Server with WithProbes are answered before any
// middleware, so they are never limited.
//
// Draft: the API is up for review; the middleware passes every request through
// and ClientIP / ClientSubject are not implemented yet.
package middleware

import (
	"errors"
	"fmt"
	"net/http"
	"net/netip"

	"github.com/eidon-go/core/contrib/ratelimit"
)

var (
	// ErrInvalidConfig is returned by New for a nil limiter or rules source.
	ErrInvalidConfig = errors.New("ratelimit/middleware: invalid config")

	// ErrInvalidRules is wrapped by every Rules.Validate error.
	ErrInvalidRules = errors.New("ratelimit/middleware: invalid rules")
)

// Decision describes a rejected request (WithOnLimited) or a shadowed one
// (logs).
type Decision struct {
	// Rule is the rule name: DefaultRule or the Path of the matching Route,
	// after the WithName prefix.
	Rule string

	// Result is the limiter's decision; the zero value when Err is set.
	Result ratelimit.Result

	// Shadow reports that the request was let through by a shadow rule.
	Shadow bool

	// Err is the store error of a fail-closed rule: the request is rejected
	// because the limit could not be checked, not because it was exceeded.
	Err error
}

// New returns a middleware that counts every request against the rules that
// rules returns at that moment. A nil *Rules from rules, or Enabled false,
// passes everything.
//
// A request is matched by r.URL.Path, as is and case-sensitive, against the
// Routes. It is counted against the matching route first, then against
// Default: a request the route rejects does not count against Default; one
// Default rejects stays counted by the route (the stricter error). Requests
// within every limit pass; others get the WithOnLimited response.
//
// Exempt networks are matched by ClientIP (with WithTrustedProxies), also
// when WithSubject counts by user. A request without a subject ("") is not
// limited.
//
// When the store fails, a rule passes the request and logs (fail open),
// unless it is FailClosed: then the request is rejected with Decision.Err
// set. A shadow rule never rejects, FailClosed or not.
//
// rules is called on every request and must be cheap and safe for concurrent
// use: typically the Load of an atomic.Pointer the service replaces when its
// config changes. New validates the first rules and returns their error. Every
// later *Rules is validated once, the first time the middleware sees that
// pointer: an invalid one is logged and ignored, and the last valid rules stay
// in force. Validate before publishing anyway, to report the error where the
// config is read.
//
// New returns ErrInvalidConfig for a nil limiter or rules source, a
// WithIPv6Prefix outside 1..128, or an invalid or non-canonical
// WithTrustedProxies prefix.
func New(
	limiter ratelimit.Limiter,
	rules func() *Rules,
	opts ...Option,
) (func(http.Handler) http.Handler, error) {
	if limiter == nil {
		return nil, fmt.Errorf("%w: nil limiter", ErrInvalidConfig)
	}

	if rules == nil {
		return nil, fmt.Errorf("%w: nil rules source", ErrInvalidConfig)
	}

	o := newOptions(opts)
	if err := o.validate(); err != nil {
		return nil, err
	}

	if err := rules().Validate(); err != nil {
		return nil, err
	}

	return func(next http.Handler) http.Handler { return next }, nil
}

// ClientIP returns the address of the client of r. It is the peer of the
// connection (r.RemoteAddr), unless that peer is a trusted proxy: then it is
// the rightmost X-Forwarded-For entry that is not a trusted proxy (several
// X-Forwarded-For fields are read as one list), or the leftmost entry when
// every entry is a trusted proxy. Entries left of it are written by the
// client and never believed. An unparsable entry ends the walk: ok is false
// rather than a guess. Forwarded (RFC 7239) and
// X-Real-IP are not read. An IPv4-mapped IPv6 address is returned as IPv4.
// ok is false when no valid address is found.
func ClientIP(_ *http.Request, _ ...netip.Prefix) (netip.Addr, bool) {
	return netip.Addr{}, false
}

// ClientSubject is the default subject: ClientIP, with an IPv6 address cut to
// its leading ipv6Bits bits (IPv4-mapped addresses are IPv4 and are not cut);
// "" when there is no valid address.
func ClientSubject(_ *http.Request, _ int, _ ...netip.Prefix) string {
	return ""
}
