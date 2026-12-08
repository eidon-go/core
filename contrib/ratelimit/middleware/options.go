package middleware

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// DefaultIPv6PrefixBits is the default of WithIPv6Prefix: a client usually
// holds a whole /64, so counting single IPv6 addresses limits nothing.
const DefaultIPv6PrefixBits = 64

// Option configures New. Options are static: everything that changes at
// runtime belongs in Rules.
type Option func(*options)

type options struct {
	name           string
	subject        func(r *http.Request, client string) string
	trustedProxies []netip.Prefix
	ipv6Bits       int
	onLimited      func(http.ResponseWriter, *http.Request, Decision)
	headers        bool
	logger         *slog.Logger
	meterProvider  metric.MeterProvider
}

func newOptions(opts []Option) options {
	o := options{
		name:           "",
		subject:        nil,
		trustedProxies: nil,
		ipv6Bits:       DefaultIPv6PrefixBits,
		onLimited:      nil,
		headers:        false,
		logger:         slog.Default(),
		meterProvider:  otel.GetMeterProvider(),
	}

	for _, opt := range opts {
		opt(&o)
	}

	o.logger = o.logger.With(slog.String("component", "ratelimit"))

	return o
}

func (o options) validate() error {
	var errs []error

	if o.ipv6Bits < 1 || o.ipv6Bits > 128 {
		errs = append(errs, fmt.Errorf("%w: IPv6 prefix /%d outside 1..128", ErrInvalidConfig, o.ipv6Bits))
	}

	for idx, prefix := range o.trustedProxies {
		if err := checkPrefix(ErrInvalidConfig, "trusted proxies", idx, prefix); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// checkPrefix rejects an invalid prefix and one with host bits set
// ("10.0.0.5/8"), which usually means a typo in the length.
func checkPrefix(sentinel error, field string, idx int, prefix netip.Prefix) error {
	if !prefix.IsValid() {
		return fmt.Errorf("%w: %s[%d]: invalid prefix", sentinel, field, idx)
	}

	if prefix != prefix.Masked() {
		return fmt.Errorf("%w: %s[%d]: %s has host bits set, want %s",
			sentinel, field, idx, prefix, prefix.Masked())
	}

	return nil
}

// WithName sets the prefix of every rule name ("<name>:default",
// "<name>:/pkg.v1.Service/Method"): two servers of one service that share a
// limiter keep their counters and metrics apart. Default none.
func WithName(name string) Option {
	return func(o *options) { o.name = name }
}

// WithSubject sets who a request is counted for. client is the default
// subject (ClientSubject with the trusted proxies and the IPv6 prefix of the
// options), so the user of an authenticated request falls back to it:
//
//	middleware.WithSubject(func(r *http.Request, client string) string {
//		if user, ok := auth.User(r.Context()); ok {
//			return "user:" + user.ID
//		}
//		if client == "" {
//			return "" // no address: not limited, not one shared counter
//		}
//		return "ip:" + client
//	})
//
// An empty subject is not limited; client is "" when the request has no
// valid address.
func WithSubject(subject func(r *http.Request, client string) string) Option {
	return func(o *options) { o.subject = subject }
}

// WithTrustedProxies sets the networks of the proxies in front of the server
// whose X-Forwarded-For entries are believed. Default none: the header is
// ignored and the client is the peer of the connection. Never trust a proxy
// that passes on a client's own X-Forwarded-For. The proxies are static (the
// network in front of the server); Rules.Exempt, matched by the client
// address they produce, is live.
func WithTrustedProxies(prefixes ...netip.Prefix) Option {
	return func(o *options) { o.trustedProxies = prefixes }
}

// WithIPv6Prefix sets how many leading bits of an IPv6 client address make the
// subject (default DefaultIPv6PrefixBits; 128: the whole address).
func WithIPv6Prefix(bits int) Option {
	return func(o *options) { o.ipv6Bits = bits }
}

// WithOnLimited sets the response to a rejected request, e.g. a Connect error
// in the service's error format. Default: 429 Too Many Requests with a
// Retry-After header (whole seconds, rounded up) and a plain-text body; 503
// Service Unavailable without Retry-After when a fail-closed rule could not
// check its limit (Decision.Err set). The rejection is counted in
// ratelimit.rejected before onLimited is called.
func WithOnLimited(onLimited func(http.ResponseWriter, *http.Request, Decision)) Option {
	return func(o *options) { o.onLimited = onLimited }
}

// WithRateLimitHeaders adds the RateLimit-Policy and RateLimit fields of
// draft-ietf-httpapi-ratelimit-headers (revision 11) to every response the
// middleware counted, one item per rule:
//
//	RateLimit-Policy: "default";q=600;w=60
//	RateLimit: "default";r=42;t=7
//
// q is Rate, w is Period, r is Remaining and t is ResetAfter; w and t are
// whole seconds rounded up, w at least 1 (a Period under a second is sent as
// w=1 with q scaled to it, rounded down). The burst has no parameter in the
// draft and is not sent; r tells a client what it may send right now. No
// partition key (pk) is sent. Off by default: the draft is not a standard
// yet, and the fields tell any client the capacity of the service.
func WithRateLimitHeaders(enabled bool) Option {
	return func(o *options) { o.headers = enabled }
}

// WithLogger sets the logger (default slog.Default()), with a "component"
// attribute "ratelimit": store errors, invalid limits and shadowed requests.
// The logs are throttled per rule and kind (an attack shadowed or a store
// outage logs a summary, not every request); the metrics count everything.
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithMeterProvider sets the meter provider of the ratelimit.shadowed and
// ratelimit.rejected metrics (default the otel global at New time).
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(o *options) {
		if provider != nil {
			o.meterProvider = provider
		}
	}
}

// Telemetry is the set of OpenTelemetry providers the middleware uses; the
// otel module's Provider satisfies it.
type Telemetry interface {
	MeterProvider() metric.MeterProvider
}

// WithTelemetry sets the meter provider from telemetry. A nil telemetry is
// ignored.
func WithTelemetry(telemetry Telemetry) Option {
	return func(o *options) {
		if telemetry != nil {
			WithMeterProvider(telemetry.MeterProvider())(o)
		}
	}
}
