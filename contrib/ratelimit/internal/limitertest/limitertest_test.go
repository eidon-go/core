package limitertest_test

import (
	"testing"
	"time"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/limitertest"
)

// TestRun runs the suite against the memory limiter, so the suite itself is
// checked (and covered) in its own package; the limiter packages run it too.
func TestRun(t *testing.T) {
	t.Parallel()

	limitertest.Run(t, func(*testing.T) (ratelimit.Limiter, func(time.Duration)) {
		clock := limitertest.NewClock()

		return ratelimit.NewMemory(ratelimit.WithClock(clock.Now)), clock.Advance
	})
}
