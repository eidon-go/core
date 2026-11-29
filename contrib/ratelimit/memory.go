package ratelimit

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/eidon-go/core/contrib/ratelimit/internal/gcra"
	"github.com/eidon-go/core/contrib/ratelimit/internal/telemetry"
)

const (
	// minSweep is the size below which the memory limiter never sweeps.
	minSweep = 1024

	// sweepGrowth is how much the entries grow between two sweeps.
	sweepGrowth = 2
)

// Memory is a Limiter that counts in process memory, with the same algorithm
// and results as the redis sub-package (both count in microseconds): for
// tests, and for services that run one instance.
//
// It starts no goroutines and needs no shutdown. Memory stays bounded by the
// subjects active within their limits' periods: a subject back to its full
// burst carries no state, and the entries of such subjects — also of subjects
// that never come back (rotated client addresses) — are dropped by a sweep
// that runs once the entries have doubled, or as many calls as there are
// entries have been made, since the last one: amortized O(1) per call. Like
// Redis, it keeps a SHA-256 of the subject, not the subject.
type Memory struct {
	mu      sync.Mutex
	state   map[memoryKey]int64 // theoretical arrival time, µs since the epoch
	sweepAt int                 // entries or calls that trigger the next sweep
	calls   int                 // counting calls since the last sweep

	opts    options
	metrics *telemetry.Metrics
}

// memoryKey keeps the rule apart from the hashed subject.
type memoryKey struct {
	rule    string
	subject [sha256.Size]byte
}

var _ Limiter = (*Memory)(nil)

// NewMemory returns an empty in-memory limiter.
func NewMemory(opts ...Option) *Memory {
	o := newOptions(opts)

	return &Memory{
		mu:      sync.Mutex{},
		state:   map[memoryKey]int64{},
		sweepAt: minSweep,
		calls:   0,
		opts:    o,
		metrics: telemetry.NewMetrics(o.meterProvider),
	}
}

// Allow implements Limiter.
func (m *Memory) Allow(ctx context.Context, rule, subject string, limit Limit) (Result, error) {
	return m.AllowN(ctx, rule, subject, limit, 1)
}

// AllowN implements Limiter.
func (m *Memory) AllowN(ctx context.Context, rule, subject string, limit Limit, n int) (Result, error) {
	if err := ValidateCall(rule, subject, limit, n); err != nil {
		return Result{}, err
	}

	start := time.Now()
	res := m.decide(rule, subject, limit, n, true)

	m.metrics.Record(ctx, rule, start, true, resultName(res))

	return res, nil
}

// Peek implements Limiter.
func (m *Memory) Peek(ctx context.Context, rule, subject string, limit Limit) (Result, error) {
	if err := ValidateCall(rule, subject, limit, 1); err != nil {
		return Result{}, err
	}

	start := time.Now()
	res := m.decide(rule, subject, limit, 1, false)

	m.metrics.Record(ctx, rule, start, false, "")

	return res, nil
}

// Reset implements Limiter.
func (m *Memory) Reset(ctx context.Context, rule, subject string) error {
	if err := ValidateKey(rule, subject); err != nil {
		return err
	}

	start := time.Now()

	m.mu.Lock()
	delete(m.state, keyOf(rule, subject))
	m.mu.Unlock()

	m.metrics.Record(ctx, rule, start, false, "")

	return nil
}

func (m *Memory) decide(rule, subject string, limit Limit, n int, count bool) Result {
	key := keyOf(rule, subject)
	now := m.opts.now().UnixMicro()

	m.mu.Lock()
	defer m.mu.Unlock()

	d := gcra.Decide(gcra.Params{
		Now:      now,
		TAT:      m.state[key],
		Interval: gcra.Interval(limit.Period, limit.Rate),
		Burst:    int64(limit.EffectiveBurst()),
		N:        int64(n),
	})

	if count {
		if d.Allowed {
			m.state[key] = d.TAT
		}

		m.calls++
		m.sweep(now)
	}

	return result(limit, d)
}

// sweep drops the subjects back to their full burst once the map has doubled
// since the last sweep, or once as many counting calls as there are entries
// were made: a sweep of k entries follows at least k calls, amortized O(1)
// per call. m.mu is held.
func (m *Memory) sweep(now int64) {
	if len(m.state) < m.sweepAt && m.calls < max(len(m.state), minSweep) {
		return
	}

	for key, tat := range m.state {
		if tat <= now {
			delete(m.state, key)
		}
	}

	m.sweepAt = max(sweepGrowth*len(m.state), minSweep)
	m.calls = 0
}

func keyOf(rule, subject string) memoryKey {
	return memoryKey{rule: rule, subject: sha256.Sum256([]byte(subject))}
}

func result(limit Limit, d gcra.Decision) Result {
	limit.Burst = limit.EffectiveBurst()

	return Result{
		Allowed:    d.Allowed,
		Limit:      limit,
		Remaining:  int(d.Remaining),
		RetryAfter: time.Duration(d.RetryAfter) * time.Microsecond,
		ResetAfter: time.Duration(d.ResetAfter) * time.Microsecond,
	}
}

func resultName(res Result) string {
	if res.Allowed {
		return telemetry.ResultAllowed
	}

	return telemetry.ResultLimited
}
