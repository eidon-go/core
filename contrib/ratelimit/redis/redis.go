// Package redis is a ratelimit.Limiter that counts in Redis: every instance
// of a service shares the counters. It is a package of its own so that the
// ratelimit package and its middleware build without go-redis.
//
// It runs on a go-redis UniversalClient (single node, cluster, Sentinel) and
// needs Redis 5 or later: the script reads the server's clock with TIME.
package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/gcra"
	"github.com/eidon-go/core/contrib/ratelimit/internal/telemetry"
)

// ErrInvalidConfig is wrapped by every Config.Validate error and returned by
// New for a nil client.
var ErrInvalidConfig = errors.New("ratelimit/redis: invalid config")

// errBadReply is wrapped when the script answers something unexpected.
var errBadReply = errors.New("ratelimit/redis: unexpected script reply")

const (
	// replyLen is the number of values of a script reply.
	replyLen = 4

	// callIDLen is the length of a call id: 60 random bits in base32, unique
	// among the few calls of one key a retry can meet.
	callIDLen = 12
)

// Limiter counts in Redis. One call is one round trip: a Lua script on one
// key, <Prefix>:{<sha256(subject)>}:<rule>. Every counting call carries a
// random id; the key keeps the ids of its last 4 counted calls with the state.
// A script go-redis resends after a broken connection is recognised and
// answered "allowed" once more instead of being counted twice and denied by
// its own first run — unless more than 3 other calls of the same subject and
// rule were counted between the first run and the retry (it is then denied),
// or the key expired in between (it is then counted again). A retry comes
// within Config.Timeout, so both are rare. The braces are a cluster hash
// tag: every rule of one subject lives in one slot, so several of them can
// later be checked in one script. The key holds one timestamp and expires
// once the subject is back to its full burst. The script computes RetryAfter
// and ResetAfter from the server's clock, so the clocks of the service
// instances and replica expiry do not matter.
//
// Store failures and Config.Timeout are reported as ratelimit.ErrUnavailable.
// In ratelimit.decisions such a call is "canceled" when the caller's context
// had already ended (cancelled or past its deadline) before the store call, or
// was cancelled explicitly (context.Canceled) during it: a client that went
// away is not a store outage. Every other failure is "error" — including a
// call whose caller's deadline expired while waiting for the store, since a
// store that hangs shows up exactly that way. errors.Is on the returned error
// still sees the caller's deadline (see unavailable); only the metric is
// narrower.
//
// A Limiter has no lifecycle of its own: the client belongs to whoever
// created it (the redis module's Client). Register the servers that use the
// limiter after that client, so they shut down first.
type Limiter struct {
	client  goredis.UniversalClient
	cfg     Config
	metrics *telemetry.Metrics
}

var _ ratelimit.Limiter = (*Limiter)(nil)

// New returns a limiter on client. It does no I/O: the script is loaded on
// first use. A nil client is ErrInvalidConfig.
func New(client goredis.UniversalClient, cfg Config, opts ...Option) (*Limiter, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: nil redis client", ErrInvalidConfig)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	o := newOptions(opts)

	return &Limiter{client: client, cfg: cfg.withDefaults(), metrics: telemetry.NewMetrics(o.meterProvider)}, nil
}

// Allow implements ratelimit.Limiter.
func (l *Limiter) Allow(ctx context.Context, rule, subject string, limit ratelimit.Limit) (ratelimit.Result, error) {
	return l.AllowN(ctx, rule, subject, limit, 1)
}

// AllowN implements ratelimit.Limiter.
func (l *Limiter) AllowN(
	ctx context.Context,
	rule, subject string,
	limit ratelimit.Limit,
	n int,
) (ratelimit.Result, error) {
	if err := ratelimit.ValidateCall(rule, subject, limit, n); err != nil {
		return ratelimit.Result{}, fmt.Errorf("ratelimit/redis: %w", err)
	}

	endedBefore := ended(ctx) != nil

	start := time.Now()
	res, err := l.run(ctx, rule, subject, limit, n, true)

	l.metrics.Record(ctx, rule, start, true, resultName(ctx, endedBefore, res, err))

	return res, err
}

// Peek implements ratelimit.Limiter.
func (l *Limiter) Peek(ctx context.Context, rule, subject string, limit ratelimit.Limit) (ratelimit.Result, error) {
	if err := ratelimit.ValidateCall(rule, subject, limit, 1); err != nil {
		return ratelimit.Result{}, fmt.Errorf("ratelimit/redis: %w", err)
	}

	start := time.Now()
	res, err := l.run(ctx, rule, subject, limit, 1, false)

	l.metrics.Record(ctx, rule, start, false, "")

	return res, err
}

// Reset implements ratelimit.Limiter.
func (l *Limiter) Reset(ctx context.Context, rule, subject string) error {
	if err := ratelimit.ValidateKey(rule, subject); err != nil {
		return fmt.Errorf("ratelimit/redis: %w", err)
	}

	ctx, cancel := l.withTimeout(ctx)
	defer cancel()

	start := time.Now()
	err := l.client.Del(ctx, l.key(rule, subject)).Err()

	l.metrics.Record(ctx, rule, start, false, "")

	if err != nil {
		return unavailable(ctx, err)
	}

	return nil
}

func (l *Limiter) run(
	ctx context.Context,
	rule, subject string,
	limit ratelimit.Limit,
	n int,
	count bool,
) (ratelimit.Result, error) {
	ctx, cancel := l.withTimeout(ctx)
	defer cancel()

	callID := "" // Peek: count nothing
	if count {
		callID = rand.Text()[:callIDLen] // makes a resent script (go-redis retries) count once
	}

	reply, err := gcraScript.Run(ctx, l.client, []string{l.key(rule, subject)},
		gcra.Interval(limit.Period, limit.Rate), limit.EffectiveBurst(), n, callID, recentCalls).Int64Slice()
	if err != nil {
		return ratelimit.Result{}, unavailable(ctx, err)
	}

	if len(reply) != replyLen {
		return ratelimit.Result{}, unavailable(ctx, fmt.Errorf("%w: %v", errBadReply, reply))
	}

	limit.Burst = limit.EffectiveBurst()

	return ratelimit.Result{
		Allowed:    reply[0] == 1,
		Limit:      limit,
		Remaining:  int(reply[1]),
		RetryAfter: time.Duration(reply[2]) * time.Microsecond,
		ResetAfter: time.Duration(reply[3]) * time.Microsecond,
	}, nil
}

func (l *Limiter) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if l.cfg.Timeout < 0 {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, l.cfg.Timeout)
}

// key is <Prefix>:{<sha256(subject)>}:<rule>.
func (l *Limiter) key(rule, subject string) string {
	sum := sha256.Sum256([]byte(subject))

	return l.cfg.Prefix + ":{" + hex.EncodeToString(sum[:]) + "}:" + rule
}

// unavailable wraps a store error. When ctx ended (the caller's cancel, its
// deadline or Config.Timeout), its error joins the chain — go-redis may report
// it as a network timeout — so errors.Is(err, context.Canceled) tells a client
// that went away from an outage. A deadline that has passed counts as ended
// even before ctx's timer fired: the socket deadline may fire first.
func unavailable(ctx context.Context, err error) error {
	if cerr := ended(ctx); cerr != nil && !errors.Is(err, cerr) {
		return fmt.Errorf("%w: %w (%w)", ratelimit.ErrUnavailable, err, cerr)
	}

	return fmt.Errorf("%w: %w", ratelimit.ErrUnavailable, err)
}

// ended returns why ctx ended, nil while it is live. A deadline that has
// passed is context.DeadlineExceeded even before ctx's timer fired.
func ended(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err //nolint:wrapcheck // the cause as is, matched with errors.Is
	}

	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	return nil
}

// resultName is the ratelimit.result of a counting call. ctx is the caller's
// context, not the one run bounds with Config.Timeout; endedBefore tells
// whether it had ended before the store call. A failed call is "canceled"
// only when the caller's context had ended before the call or was cancelled
// explicitly (context.Canceled). A caller deadline that expires during the
// call stays "error", like a call cut by Config.Timeout: with a store that
// hangs, that is the main outage signal. This is narrower than ended, which
// unavailable uses to match errors, not to alert.
func resultName(ctx context.Context, endedBefore bool, res ratelimit.Result, err error) string {
	switch {
	case err != nil && (endedBefore || errors.Is(ctx.Err(), context.Canceled)):
		return telemetry.ResultCanceled
	case err != nil:
		return telemetry.ResultError
	case res.Allowed:
		return telemetry.ResultAllowed
	default:
		return telemetry.ResultLimited
	}
}
