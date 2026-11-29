package ratelimit_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/limitertest"
)

func TestMemory(t *testing.T) {
	t.Parallel()

	limitertest.Run(t, func(*testing.T) (ratelimit.Limiter, func(time.Duration)) {
		clock := limitertest.NewClock()

		return ratelimit.NewMemory(ratelimit.WithClock(clock.Now)), clock.Advance
	})
}

func TestMemoryConcurrentCallsShareTheBurst(t *testing.T) {
	t.Parallel()

	clock := limitertest.NewClock()
	limiter := ratelimit.NewMemory(ratelimit.WithClock(clock.Now))
	limit := ratelimit.PerMinute(50)

	var (
		allowed atomic.Int64
		wg      sync.WaitGroup
	)

	for range 200 {
		wg.Go(func() {
			res, err := limiter.Allow(t.Context(), "login", "a@example.com", limit)
			if err != nil {
				t.Error(err) // not require: this is not the test goroutine
			}

			if res.Allowed {
				allowed.Add(1)
			}
		})
	}

	wg.Wait()
	require.Equal(t, int64(50), allowed.Load(), "exactly the burst, whatever the interleaving")
}
