package gcra_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/eidon-go/core/contrib/ratelimit/internal/gcra"
)

const second = 1_000_000 // µs

func TestDecideBurstThenOnePerInterval(t *testing.T) {
	t.Parallel()

	// 5 per second, burst 5: interval 200ms.
	var (
		now int64 = 100 * second
		tat int64
	)

	for i := range 5 {
		d := gcra.Decide(gcra.Params{Now: now, TAT: tat, Interval: second / 5, Burst: 5, N: 1})
		assert.True(t, d.Allowed, "request %d of the burst", i)
		assert.Equal(t, int64(4-i), d.Remaining)
		assert.Equal(t, int64(i+1)*second/5, d.ResetAfter)

		tat = d.TAT
	}

	d := gcra.Decide(gcra.Params{Now: now, TAT: tat, Interval: second / 5, Burst: 5, N: 1})
	assert.False(t, d.Allowed)
	assert.Equal(t, tat, d.TAT, "a rejected request is not counted")
	assert.Equal(t, int64(second/5), d.RetryAfter)
	assert.Equal(t, int64(second), d.ResetAfter)
	assert.Zero(t, d.Remaining)

	d = gcra.Decide(gcra.Params{Now: now + second/5, TAT: tat, Interval: second / 5, Burst: 5, N: 1})
	assert.True(t, d.Allowed, "one interval later")
	assert.Zero(t, d.Remaining)
}

func TestDecideWeights(t *testing.T) {
	t.Parallel()

	p := gcra.Params{Now: 10 * second, TAT: 0, Interval: second, Burst: 3, N: 3}

	d := gcra.Decide(p)
	assert.True(t, d.Allowed, "the whole burst at once")
	assert.Zero(t, d.Remaining)

	p.TAT, p.N = d.TAT, 2
	p.Now += second

	d = gcra.Decide(p)
	assert.False(t, d.Allowed, "one interval refills one, not two")
	assert.Equal(t, int64(second), d.RetryAfter)
	assert.Equal(t, int64(1), d.Remaining, "a request of weight 1 still fits")
}

func TestInterval(t *testing.T) {
	t.Parallel()

	assert.Equal(t, int64(second/5), gcra.Interval(time.Second, 5))
	assert.Equal(t, int64(8_571_428), gcra.Interval(time.Minute, 7), "truncated to whole microseconds")
	assert.Equal(t, int64(1), gcra.Interval(time.Second, 1_000_000))
}

func TestDecideIdleSubjectIsFull(t *testing.T) {
	t.Parallel()

	stale := gcra.Decide(gcra.Params{Now: 50 * second, TAT: 10 * second, Interval: second, Burst: 2, N: 1})
	fresh := gcra.Decide(gcra.Params{Now: 50 * second, TAT: 0, Interval: second, Burst: 2, N: 1})
	assert.Equal(t, fresh, stale, "a TAT in the past is no state")
}
