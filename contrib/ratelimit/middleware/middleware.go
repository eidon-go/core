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
package middleware

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/eidon-go/core/contrib/ratelimit"
)

// scopeName is the instrumentation scope of the middleware's metrics.
const scopeName = "github.com/eidon-go/core/contrib/ratelimit/middleware"

// reasonKey is the attribute of ratelimit.rejected that tells an exhausted
// limit (reasonLimited) from a fail-closed store error (reasonUnavailable).
const (
	reasonKey = attribute.Key("ratelimit.reason")

	reasonLimited     = "limited"
	reasonUnavailable = "unavailable"
)

var (
	// ErrInvalidConfig is returned by New for a nil limiter or rules source.
	ErrInvalidConfig = errors.New("ratelimit/middleware: invalid config")

	// ErrInvalidRules is wrapped by every Rules.Validate error.
	ErrInvalidRules = errors.New("ratelimit/middleware: invalid rules")
)

// Decision describes a rejected request, for WithOnLimited. A shadow rule
// never rejects, so it never makes one.
type Decision struct {
	// Rule is the rule name: DefaultRule or the Path of the matching Route,
	// after the WithName prefix.
	Rule string

	// Result is the limiter's decision; the zero value when Err is set.
	Result ratelimit.Result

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
// set. A shadow rule never rejects, FailClosed or not. A request whose client
// went away (its context ended) passes without a log.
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

	first := rules()
	if err := first.Validate(); err != nil {
		return nil, err
	}

	meter := o.meterProvider.Meter(scopeName)

	handler := &limiterMiddleware{
		limiter:  limiter,
		rules:    rules,
		opts:     o,
		logs:     newLogThrottle(o.logger),
		shadowed: requestCounter(meter, "ratelimit.shadowed", "Requests a shadow rate limit rule let through."),
		rejected: requestCounter(meter, "ratelimit.rejected", "Requests the rate limit middleware rejected."),
		state:    atomic.Pointer[rulesState]{},
	}
	handler.state.Store(&rulesState{seen: first, active: compile(first, o.name)})

	return handler.wrap, nil
}

type limiterMiddleware struct {
	limiter  ratelimit.Limiter
	rules    func() *Rules
	opts     options
	logs     *logThrottle
	shadowed metric.Int64Counter
	rejected metric.Int64Counter
	state    atomic.Pointer[rulesState]
}

// requestCounter creates a {request} counter on meter. One the meter fails to
// create is reported to the otel error handler and replaced by a no-op one:
// metrics never stop the middleware.
func requestCounter(meter metric.Meter, name, description string) metric.Int64Counter {
	counter, err := meter.Int64Counter(name, metric.WithDescription(description), metric.WithUnit("{request}"))
	if err != nil {
		otel.Handle(err)

		counter, _ = noop.NewMeterProvider().Meter(scopeName).Int64Counter(name)
	}

	return counter
}

// rulesState is the last *Rules seen and the compiled rules in force.
type rulesState struct {
	seen   *Rules
	active *compiled // nil: pass everything
}

func (l *limiterMiddleware) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.limit(w, r) {
			next.ServeHTTP(w, r)
		}
	})
}

// current returns the compiled rules for the *Rules the source returns now,
// validating a new pointer once.
func (l *limiterMiddleware) current(ctx context.Context) *compiled {
	for {
		// The state first, then the source: a source read older than the state
		// can then only lose the swap below, never replace newer rules.
		state := l.state.Load()
		rules := l.rules()

		if state.seen == rules {
			return state.active
		}

		next := &rulesState{seen: rules, active: state.active}

		if err := rules.Validate(); err != nil {
			l.opts.logger.ErrorContext(ctx, "rate limit rules ignored, the last valid rules stay",
				slog.Any("error", err))
		} else {
			next.active = compile(rules, l.opts.name)
		}

		if l.state.CompareAndSwap(state, next) {
			return next.active
		}
		// Another request changed the state meanwhile: read both again.
	}
}

// limit counts r and reports whether it may pass; when not, it has answered.
func (l *limiterMiddleware) limit(w http.ResponseWriter, r *http.Request) bool {
	ctx := r.Context()

	rules := l.current(ctx)
	if rules == nil || !rules.enabled {
		return true
	}

	subject := l.subject(r, rules)
	if subject == "" {
		return true
	}

	var items []counted

	for _, rule := range rules.match(r.URL.Path) {
		rejected, item := l.check(ctx, rules, rule, subject)
		if item != nil {
			items = append(items, *item)
		}

		if rejected != nil {
			l.writeHeaders(w, items)
			l.reject(w, r, *rejected)

			return false
		}
	}

	l.writeHeaders(w, items)

	return true
}

// subject returns who r is counted for; "" for an exempt client or a request
// without a subject.
func (l *limiterMiddleware) subject(r *http.Request, rules *compiled) string {
	addr, hasAddr := ClientIP(r, l.opts.trustedProxies...)
	if hasAddr && rules.exempt(addr) {
		return ""
	}

	client := ""
	if hasAddr {
		client = subjectOf(addr, l.opts.ipv6Bits)
	}

	if l.opts.subject == nil {
		return client
	}

	return l.opts.subject(r, client)
}

func (l *limiterMiddleware) writeHeaders(w http.ResponseWriter, items []counted) {
	if l.opts.headers {
		setRateLimitHeaders(w.Header(), items)
	}
}

// check counts the request against rule. rejected is set when the request
// must not pass, item when the limiter decided.
func (l *limiterMiddleware) check(
	ctx context.Context,
	rules *compiled,
	rule *compiledRule,
	subject string,
) (*Decision, *counted) {
	shadow := rules.shadow || rule.Shadow

	res, err := l.limiter.Allow(ctx, rule.name, subject, rule.Limit)
	if err != nil {
		return l.failed(ctx, rule, shadow, err), nil
	}

	item := &counted{rule: rule.name, result: res}

	if res.Allowed {
		return nil, item
	}

	if shadow {
		l.shadowed.Add(ctx, 1, metric.WithAttributes(ruleAttr(rule.name)))
		l.logs.log(ctx, slog.LevelInfo, rule.name, kindShadowed,
			"rate limit exceeded, shadow rule let the request through",
			slog.Duration("retry_after", res.RetryAfter))

		return nil, item
	}

	return &Decision{Rule: rule.name, Result: res, Err: nil}, item
}

// failed handles a limiter error and returns the rejection, if any: invalid
// limits and gone clients pass, store errors pass unless the rule fails
// closed.
func (l *limiterMiddleware) failed(ctx context.Context, rule *compiledRule, shadow bool, err error) *Decision {
	switch {
	case ctx.Err() != nil:
		return nil
	case errors.Is(err, ratelimit.ErrInvalidLimit), errors.Is(err, ratelimit.ErrInvalidKey):
		l.logs.log(ctx, slog.LevelError, rule.name, kindInvalidLimit, "rate limit not checked: invalid limit",
			slog.Any("error", err))

		return nil
	}

	failClosed := rule.FailClosed && !shadow

	l.logs.log(ctx, slog.LevelError, rule.name, kindStoreError, "rate limit not checked: store unavailable",
		slog.Any("error", err), slog.Bool("fail_closed", failClosed))

	if !failClosed {
		return nil
	}

	var none ratelimit.Result

	return &Decision{Rule: rule.name, Result: none, Err: err}
}

// reject counts the rejection in ratelimit.rejected, then answers with the
// WithOnLimited response or the default 429/503.
func (l *limiterMiddleware) reject(w http.ResponseWriter, r *http.Request, d Decision) {
	reason := reasonLimited
	if d.Err != nil {
		reason = reasonUnavailable
	}

	l.rejected.Add(r.Context(), 1, metric.WithAttributes(ruleAttr(d.Rule), reasonKey.String(reason)))

	if l.opts.onLimited != nil {
		l.opts.onLimited(w, r, d)

		return
	}

	if d.Err != nil {
		http.Error(w, "rate limit unavailable", http.StatusServiceUnavailable)

		return
	}

	w.Header().Set("Retry-After", strconv.Itoa(ceilSeconds(d.Result.RetryAfter)))
	http.Error(w, "too many requests", http.StatusTooManyRequests)
}
