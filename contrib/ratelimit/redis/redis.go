// Package redis is a ratelimit.Limiter that counts in Redis: every instance
// of a service shares the counters. It is a package of its own so that the
// ratelimit package and its middleware build without go-redis.
//
// It runs on a go-redis UniversalClient (single node, cluster, Sentinel) and
// needs Redis 5 or later: the script reads the server's clock with TIME.
//
// Draft: the API is up for review; the Limiter methods validate their
// arguments and are not implemented yet.
package redis

import (
	"context"
	"errors"
	"fmt"

	goredis "github.com/redis/go-redis/v9"

	"github.com/eidon-go/core/contrib/ratelimit"
)

// ErrInvalidConfig is wrapped by every Config.Validate error and returned by
// New for a nil client.
var ErrInvalidConfig = errors.New("ratelimit/redis: invalid config")

// errNotImplemented marks the bodies of this API draft.
var errNotImplemented = errors.New("ratelimit/redis: not implemented")

// Limiter counts in Redis. One call is one round trip: a Lua script on one
// key, <Prefix>:{<sha256(subject)>}:<rule>. The braces are a cluster hash
// tag: every rule of one subject lives in one slot, so several of them can
// later be checked in one script. The key holds one timestamp and expires
// once the subject is back to its full burst. The script computes RetryAfter
// and ResetAfter from the server's clock, so the clocks of the service
// instances and replica expiry do not matter.
//
// Store failures and Config.Timeout are reported as ratelimit.ErrUnavailable.
//
// A Limiter has no lifecycle of its own: the client belongs to whoever
// created it (the redis module's Client). Register the servers that use the
// limiter after that client, so they shut down first.
type Limiter struct {
	client goredis.UniversalClient
	cfg    Config
	opts   options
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

	return &Limiter{client: client, cfg: cfg.withDefaults(), opts: newOptions(opts)}, nil
}

// Allow implements ratelimit.Limiter.
func (l *Limiter) Allow(ctx context.Context, rule, subject string, limit ratelimit.Limit) (ratelimit.Result, error) {
	return l.AllowN(ctx, rule, subject, limit, 1)
}

// AllowN implements ratelimit.Limiter.
func (l *Limiter) AllowN(
	_ context.Context,
	rule, subject string,
	limit ratelimit.Limit,
	n int,
) (ratelimit.Result, error) {
	if err := ratelimit.ValidateCall(rule, subject, limit, n); err != nil {
		return ratelimit.Result{}, fmt.Errorf("ratelimit/redis: %w", err)
	}

	return ratelimit.Result{}, errNotImplemented
}

// Peek implements ratelimit.Limiter.
func (l *Limiter) Peek(_ context.Context, rule, subject string, limit ratelimit.Limit) (ratelimit.Result, error) {
	if err := ratelimit.ValidateCall(rule, subject, limit, 1); err != nil {
		return ratelimit.Result{}, fmt.Errorf("ratelimit/redis: %w", err)
	}

	return ratelimit.Result{}, errNotImplemented
}

// Reset implements ratelimit.Limiter.
func (l *Limiter) Reset(_ context.Context, rule, subject string) error {
	if err := ratelimit.ValidateKey(rule, subject); err != nil {
		return fmt.Errorf("ratelimit/redis: %w", err)
	}

	return errNotImplemented
}
