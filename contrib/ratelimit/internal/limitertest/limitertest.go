// Package limitertest is the behaviour every ratelimit.Limiter of the module
// shares, run against the memory limiter and the Redis one: the same calls
// must give the same results.
//
//nolint:mnd,revive,thelper,varnamelen // test scenarios: literal limits; t, then ctx; l is the limiter
package limitertest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/contrib/ratelimit"
)

// Factory returns a fresh limiter and a function that moves its clock
// forward.
type Factory func(t *testing.T) (ratelimit.Limiter, func(time.Duration))

// Clock is a manual clock for limiters that take one (ratelimit.WithClock).
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock at a fixed time.
func NewClock() *Clock {
	return &Clock{mu: sync.Mutex{}, now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

// Now returns the time of the clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

const (
	rule    = "login"
	subject = "a@example.com"
	tick    = 200 * time.Millisecond // the interval of 5 per second
)

// Run runs the shared behaviour against the limiters of factory.
func Run(t *testing.T, factory Factory) {
	t.Helper()

	tests := []struct {
		name string
		run  func(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration))
	}{
		{name: "burst then one per interval", run: burstThenOnePerInterval},
		{name: "a rejected request is not counted", run: rejectedIsNotCounted},
		{name: "explicit burst", run: explicitBurst},
		{name: "weights are all or none", run: weights},
		{name: "peek counts nothing", run: peekCountsNothing},
		{name: "reset forgets", run: resetForgets},
		{name: "rules and subjects are separate", run: separateKeys},
		{name: "a raised limit lets a subject through sooner", run: raisedLimit},
		{name: "an idle subject is back to its burst", run: idleRefill},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter, advance := factory(t)
			tt.run(t, t.Context(), limiter, advance)
		})
	}
}

func allow(t *testing.T, ctx context.Context, l ratelimit.Limiter, limit ratelimit.Limit) ratelimit.Result {
	t.Helper()

	res, err := l.Allow(ctx, rule, subject, limit)
	require.NoError(t, err)

	return res
}

func burstThenOnePerInterval(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration)) {
	limit := ratelimit.PerSecond(5)

	for i := range 5 {
		res := allow(t, ctx, l, limit)
		assert.True(t, res.Allowed, "request %d of the burst", i)
		assert.Equal(t, 4-i, res.Remaining)
		assert.Zero(t, res.RetryAfter)
		assert.Equal(t, time.Duration(i+1)*tick, res.ResetAfter)
		assert.Equal(t, ratelimit.Limit{Rate: 5, Period: time.Second, Burst: 5}, res.Limit, "burst resolved")
	}

	res := allow(t, ctx, l, limit)
	assert.False(t, res.Allowed)
	assert.Zero(t, res.Remaining)
	assert.Equal(t, tick, res.RetryAfter)
	assert.Equal(t, time.Second, res.ResetAfter)

	advance(tick)

	res = allow(t, ctx, l, limit)
	assert.True(t, res.Allowed, "one interval later")
	assert.Zero(t, res.Remaining)
}

func rejectedIsNotCounted(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration)) {
	limit := ratelimit.PerSecond(1)

	assert.True(t, allow(t, ctx, l, limit).Allowed)

	for range 10 {
		assert.False(t, allow(t, ctx, l, limit).Allowed)
	}

	advance(time.Second)
	assert.True(t, allow(t, ctx, l, limit).Allowed, "retrying while limited does not extend the limit")
}

func explicitBurst(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration)) {
	limit := ratelimit.Limit{Rate: 60, Period: time.Minute, Burst: 2}

	assert.True(t, allow(t, ctx, l, limit).Allowed)
	assert.True(t, allow(t, ctx, l, limit).Allowed)

	res := allow(t, ctx, l, limit)
	assert.False(t, res.Allowed, "the burst, not the rate, is the instant capacity")
	assert.Equal(t, time.Second, res.RetryAfter)

	advance(time.Second)
	assert.True(t, allow(t, ctx, l, limit).Allowed)
}

func weights(t *testing.T, ctx context.Context, l ratelimit.Limiter, _ func(time.Duration)) {
	limit := ratelimit.PerSecond(5)

	res, err := l.AllowN(ctx, rule, subject, limit, 3)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, 2, res.Remaining)

	res, err = l.AllowN(ctx, rule, subject, limit, 3)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "3 do not fit into 2")
	assert.Equal(t, tick, res.RetryAfter)
	assert.Equal(t, 2, res.Remaining, "what smaller requests may still take")

	res, err = l.AllowN(ctx, rule, subject, limit, 2)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "the rejected call took nothing")
	assert.Zero(t, res.Remaining)
}

func peekCountsNothing(t *testing.T, ctx context.Context, l ratelimit.Limiter, _ func(time.Duration)) {
	limit := ratelimit.PerSecond(2)

	for range 5 {
		res, err := l.Peek(ctx, rule, subject, limit)
		require.NoError(t, err)
		assert.True(t, res.Allowed)
		assert.Equal(t, 1, res.Remaining, "what Allow would leave")
	}

	assert.True(t, allow(t, ctx, l, limit).Allowed)
	assert.True(t, allow(t, ctx, l, limit).Allowed)

	res, err := l.Peek(ctx, rule, subject, limit)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.Equal(t, 500*time.Millisecond, res.RetryAfter)
}

func resetForgets(t *testing.T, ctx context.Context, l ratelimit.Limiter, _ func(time.Duration)) {
	limit := ratelimit.PerHour(1)

	assert.True(t, allow(t, ctx, l, limit).Allowed)
	assert.False(t, allow(t, ctx, l, limit).Allowed)

	require.NoError(t, l.Reset(ctx, rule, subject))
	assert.True(t, allow(t, ctx, l, limit).Allowed)

	require.NoError(t, l.Reset(ctx, "never-used", subject), "resetting nothing is no error")
}

func separateKeys(t *testing.T, ctx context.Context, l ratelimit.Limiter, _ func(time.Duration)) {
	limit := ratelimit.PerHour(1)

	assert.True(t, allow(t, ctx, l, limit).Allowed)

	res, err := l.Allow(ctx, "signup", subject, limit)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "another rule")

	res, err = l.Allow(ctx, rule, "b@example.com", limit)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "another subject")
}

func raisedLimit(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration)) {
	// One request of 1 per minute holds the subject a minute: as much as ten
	// requests of 10 per minute. The new limit lets it through after one of
	// its intervals, not after the old minute.
	assert.True(t, allow(t, ctx, l, ratelimit.PerMinute(1)).Allowed)

	res := allow(t, ctx, l, ratelimit.PerMinute(1))
	assert.False(t, res.Allowed)
	assert.Equal(t, time.Minute, res.RetryAfter)

	res = allow(t, ctx, l, ratelimit.PerMinute(10))
	assert.False(t, res.Allowed)
	assert.Equal(t, 6*time.Second, res.RetryAfter, "the counted state meets the new limit")

	advance(6 * time.Second)
	assert.True(t, allow(t, ctx, l, ratelimit.PerMinute(10)).Allowed)
}

func idleRefill(t *testing.T, ctx context.Context, l ratelimit.Limiter, advance func(time.Duration)) {
	limit := ratelimit.PerSecond(5)

	for range 5 {
		allow(t, ctx, l, limit)
	}

	advance(time.Hour)

	res := allow(t, ctx, l, limit)
	assert.True(t, res.Allowed)
	assert.Equal(t, 4, res.Remaining, "the full burst again")
}
