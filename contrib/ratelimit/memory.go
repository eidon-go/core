package ratelimit

import (
	"context"
	"sync"
	"time"
)

// Memory is a Limiter that counts in process memory, with the same algorithm
// and results as the redis sub-package: for tests, and for services that run
// one instance.
//
// It starts no goroutines and needs no shutdown. Memory stays bounded by the
// subjects active within their limits' periods: a subject back to its full
// burst carries no state, and every call sweeps a few such entries, so the
// subjects that never come back (rotated client addresses) are dropped too.
type Memory struct {
	mu    sync.Mutex
	state map[string]time.Time // key -> theoretical arrival time (GCRA)
	opts  options
}

var _ Limiter = (*Memory)(nil)

// NewMemory returns an empty in-memory limiter.
func NewMemory(opts ...Option) *Memory {
	return &Memory{mu: sync.Mutex{}, state: map[string]time.Time{}, opts: newOptions(opts)}
}

// Allow implements Limiter.
func (m *Memory) Allow(ctx context.Context, rule, subject string, limit Limit) (Result, error) {
	return m.AllowN(ctx, rule, subject, limit, 1)
}

// AllowN implements Limiter.
func (m *Memory) AllowN(_ context.Context, rule, subject string, limit Limit, n int) (Result, error) {
	if err := ValidateCall(rule, subject, limit, n); err != nil {
		return Result{}, err
	}

	return Result{}, errNotImplemented
}

// Peek implements Limiter.
func (m *Memory) Peek(_ context.Context, rule, subject string, limit Limit) (Result, error) {
	if err := ValidateCall(rule, subject, limit, 1); err != nil {
		return Result{}, err
	}

	return Result{}, errNotImplemented
}

// Reset implements Limiter.
func (m *Memory) Reset(_ context.Context, rule, subject string) error {
	if err := ValidateKey(rule, subject); err != nil {
		return err
	}

	return errNotImplemented
}
