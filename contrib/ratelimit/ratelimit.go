// Package ratelimit limits how often a subject (a user, a client address, an
// account) may do something: at most Limit.Rate requests per Limit.Period,
// with Limit.Burst of them at once, counted with the generic cell rate
// algorithm (GCRA).
//
// A Limiter counts in Redis (the redis sub-package), shared by every instance
// of a service, or in process memory (NewMemory), for tests and
// single-instance services. This package and the middleware build without
// go-redis; only the redis sub-package imports it.
// The limit is an argument of every call, not of the constructor: a service
// can change it at runtime (from a hot-reloaded config) without rebuilding the
// limiter, and a change applies to the next call with the state counted so far.
//
// The middleware sub-package limits an http.Handler (Connect included) by route
// and client; handlers call a Limiter directly for limits whose subject is in
// the request body (an email at sign-in), and with Peek for limits that count
// only some outcomes (failed sign-ins).
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	// MinInterval is the shortest emission interval (Period / Rate) a Limit
	// may have: the store counts in microseconds.
	MinInterval = time.Microsecond

	// MaxSpan is the longest a Limit may hold a subject: its burst of
	// emission intervals, Period / Rate × EffectiveBurst. It keeps every
	// duration of a Result within time.Duration and every time of the Redis
	// script exact in Lua's doubles (2^53 µs).
	MaxSpan = 100 * 365 * 24 * time.Hour
)

var (
	// ErrInvalidLimit is wrapped by every Limit.Validate error, and returned by
	// a Limiter for an invalid limit or n: nothing is counted then.
	ErrInvalidLimit = errors.New("ratelimit: invalid limit")

	// ErrInvalidKey is returned by a Limiter for an empty rule or subject:
	// counting every caller without a subject under one key would limit them
	// together. Nothing is counted then.
	ErrInvalidKey = errors.New("ratelimit: invalid rule or subject")

	// ErrUnavailable is wrapped when the store failed or did not answer within
	// its timeout (redis.Config.Timeout). The Result is the zero value: whether to allow the
	// request (fail open) or not is the caller's decision. When the ctx of the
	// call ended (the client went away), the error wraps ctx.Err() too, so
	// errors.Is(err, context.Canceled) tells it from an outage.
	ErrUnavailable = errors.New("ratelimit: store unavailable")
)

// Limit allows Rate requests per Period, Burst of them at once.
//
// Requests are spread evenly: one every Period/Rate ("emission interval"). A
// subject that was idle may send Burst requests at once; after that, one per
// interval. In any time span T a subject gets at most Burst + Rate·T/Period
// requests. Burst 0 means Rate: the quota of one period may be used at once,
// as with a fixed window, but without the double quota at a window boundary.
//
// The zero value is invalid. A Limit is plain data: fill it from any config
// source; the yaml/json tags are for convenience only.
type Limit struct {
	// Rate is the number of requests per Period. > 0.
	Rate int `json:"rate" yaml:"rate"`

	// Period is the span Rate is counted over. > 0; Period/Rate must be at
	// least MinInterval, and Period/Rate × the burst at most MaxSpan.
	Period time.Duration `json:"period" yaml:"period"`

	// Burst is the number of requests an idle subject may send at once.
	// 0 means Rate; < 0 is invalid.
	Burst int `json:"burst" yaml:"burst"`
}

// PerSecond returns a Limit of rate requests per second, all of them at once.
func PerSecond(rate int) Limit { return Limit{Rate: rate, Period: time.Second, Burst: 0} }

// PerMinute returns a Limit of rate requests per minute, all of them at once.
func PerMinute(rate int) Limit { return Limit{Rate: rate, Period: time.Minute, Burst: 0} }

// PerHour returns a Limit of rate requests per hour, all of them at once.
func PerHour(rate int) Limit { return Limit{Rate: rate, Period: time.Hour, Burst: 0} }

// Validate reports every problem of l at once; each wraps ErrInvalidLimit.
func (l Limit) Validate() error {
	var errs []error

	if l.Rate <= 0 {
		errs = append(errs, fmt.Errorf("%w: rate %d must be positive", ErrInvalidLimit, l.Rate))
	}

	if l.Period <= 0 {
		errs = append(errs, fmt.Errorf("%w: period %s must be positive", ErrInvalidLimit, l.Period))
	}

	if l.Burst < 0 {
		errs = append(errs, fmt.Errorf("%w: burst %d must not be negative", ErrInvalidLimit, l.Burst))
	}

	if l.Rate > 0 && l.Period > 0 {
		interval := l.Period / time.Duration(l.Rate)

		if interval < MinInterval {
			errs = append(errs, fmt.Errorf("%w: %d per %s is more than one per %s",
				ErrInvalidLimit, l.Rate, l.Period, MinInterval))
		}

		// interval × burst > MaxSpan, without overflowing the product.
		if l.Burst >= 0 && interval > 0 && int64(l.EffectiveBurst()) > int64(MaxSpan/interval) {
			errs = append(errs, fmt.Errorf("%w: a burst of %d every %s holds a subject longer than %s",
				ErrInvalidLimit, l.EffectiveBurst(), interval, MaxSpan))
		}
	}

	return errors.Join(errs...)
}

// EffectiveBurst returns Burst, or Rate when Burst is 0.
func (l Limit) EffectiveBurst() int {
	if l.Burst == 0 {
		return l.Rate
	}

	return l.Burst
}

// Result is the decision of one call.
type Result struct {
	// Allowed reports whether the request is within the limit. A request that
	// is not allowed is not counted.
	Allowed bool

	// Limit is the limit the decision was made with, its Burst resolved
	// (EffectiveBurst).
	Limit Limit

	// Remaining is how many more requests would be allowed right now.
	Remaining int

	// RetryAfter is how long until the next request would be allowed;
	// 0 when Allowed. It is the value of a Retry-After header.
	RetryAfter time.Duration

	// ResetAfter is how long until the subject is back to its full Burst.
	ResetAfter time.Duration
}

// Limiter counts requests of subjects against limits.
//
// rule names the limit ("login", "/pkg.Service/Method"): it separates the
// counters of different limits of one subject and is the ratelimit.rule
// attribute of the metrics; keep the set of rule names small and fixed. subject is who is
// counted. Neither may be empty (ErrInvalidKey). The store keeps a SHA-256 of
// the subject, not the subject: keys have a fixed length and dumps show no
// emails in plain text, but a hash of a small space (IPv4 addresses) is easily
// reversed, so it is not anonymization. Normalizing a subject (case, spaces)
// is the caller's job.
//
// Every method validates its arguments before it reaches the store; an
// invalid call counts nothing.
type Limiter interface {
	// Allow counts one request; see AllowN.
	Allow(ctx context.Context, rule, subject string, limit Limit) (Result, error)

	// AllowN counts n requests at once when all of them fit, none otherwise.
	// The error wraps ErrInvalidLimit for an invalid limit, n < 1 or n above
	// the limit's EffectiveBurst (such a call could never be allowed; a live
	// limit whose burst is lowered below the weights callers pass turns their
	// calls into this error, not into "not allowed"), ErrInvalidKey for an
	// empty rule or subject, and ErrUnavailable when the store failed.
	AllowN(ctx context.Context, rule, subject string, limit Limit, n int) (Result, error)

	// Peek reports the decision Allow would make, without counting anything:
	// for limits that count only some outcomes. A sign-in Peeks, checks the
	// password, then calls Allow when it failed and Reset when it succeeded.
	// Peek and Allow are two calls: concurrent requests that all passed a
	// Peek may exceed the limit by their number. Errors as for AllowN.
	Peek(ctx context.Context, rule, subject string, limit Limit) (Result, error)

	// Reset forgets what was counted for the subject under rule, e.g. the
	// failed attempts of an account after a successful sign-in. Errors wrap
	// ErrInvalidKey or ErrUnavailable.
	Reset(ctx context.Context, rule, subject string) error
}

// ValidateKey reports an empty rule or subject (ErrInvalidKey). Limiter
// implementations call it first in Reset.
func ValidateKey(rule, subject string) error {
	if rule == "" || subject == "" {
		return fmt.Errorf("%w: rule %q, subject empty: %t", ErrInvalidKey, rule, subject == "")
	}

	return nil
}

// ValidateCall reports every problem of the arguments of a counting call at
// once: ValidateKey, Limit.Validate, and n below 1 or above the limit's
// EffectiveBurst (ErrInvalidLimit). Limiter implementations call it first in
// AllowN and Peek (with n 1), so every implementation rejects the same calls.
func ValidateCall(rule, subject string, limit Limit, n int) error {
	err := errors.Join(ValidateKey(rule, subject), limit.Validate())

	switch {
	case n < 1:
		err = errors.Join(err, fmt.Errorf("%w: n %d must be positive", ErrInvalidLimit, n))
	case limit.Burst >= 0 && limit.Rate > 0 && n > limit.EffectiveBurst():
		err = errors.Join(err, fmt.Errorf("%w: n %d exceeds the burst %d and could never be allowed",
			ErrInvalidLimit, n, limit.EffectiveBurst()))
	}

	return err
}
