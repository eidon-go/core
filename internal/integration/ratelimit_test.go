package integration_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/eidon-go/core/contrib/ratelimit"
	rlredis "github.com/eidon-go/core/contrib/ratelimit/redis"
)

// TestRateLimitRedis runs the GCRA script on real servers: the oldest Redis
// the module supports (TIME in scripts, effects replication) and a current one.
func TestRateLimitRedis(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("needs Docker")
	}

	for _, image := range []string{"redis:5-alpine", "redis:7.4-alpine"} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			ctr, err := tcredis.Run(t.Context(), image)
			testcontainers.CleanupContainer(t, ctr)
			require.NoError(t, err)

			uri, err := ctr.ConnectionString(t.Context())
			require.NoError(t, err)

			opts, err := goredis.ParseURL(uri)
			require.NoError(t, err)

			opts.ContextTimeoutEnabled = true
			client := goredis.NewClient(opts)

			t.Cleanup(func() { _ = client.Close() })

			limiter, err := rlredis.New(client, rlredis.Config{Prefix: "it", Timeout: time.Second})
			require.NoError(t, err)

			checkRedisLimiter(t, limiter, client)
		})
	}
}

func checkRedisLimiter(t *testing.T, limiter *rlredis.Limiter, client *goredis.Client) {
	t.Helper()

	ctx := t.Context()
	limit := ratelimit.PerHour(3) // 20 minutes apart: the test takes no measurable share of it

	for i := range 3 {
		res, err := limiter.Allow(ctx, "login", "a@example.com", limit)
		require.NoError(t, err)
		assert.True(t, res.Allowed, "request %d of the burst", i)
		assert.Equal(t, 2-i, res.Remaining)
	}

	res, err := limiter.Allow(ctx, "login", "a@example.com", limit)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.InDelta(t, (20 * time.Minute).Seconds(), res.RetryAfter.Seconds(), 5)
	assert.InDelta(t, time.Hour.Seconds(), res.ResetAfter.Seconds(), 5)

	sum := sha256.Sum256([]byte("a@example.com"))
	key := "it:{" + hex.EncodeToString(sum[:]) + "}:login"

	ttl, err := client.PTTL(ctx, key).Result()
	require.NoError(t, err)
	assert.InDelta(t, time.Hour.Seconds(), ttl.Seconds(), 5, "the key lives until the burst is back")

	peek, err := limiter.Peek(ctx, "login", "b@example.com", limit)
	require.NoError(t, err)
	assert.True(t, peek.Allowed)

	exists, err := client.Exists(ctx, "it:{"+hex.EncodeToString(sha256Of("b@example.com"))+"}:login").Result()
	require.NoError(t, err)
	assert.Zero(t, exists, "Peek writes nothing")

	require.NoError(t, limiter.Reset(ctx, "login", "a@example.com"))

	res, err = limiter.Allow(ctx, "login", "a@example.com", limit)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "after Reset")

	weighted, err := limiter.AllowN(ctx, "export", "a@example.com", ratelimit.PerMinute(10), 10)
	require.NoError(t, err)
	assert.True(t, weighted.Allowed)
	assert.Zero(t, weighted.Remaining)
}

func sha256Of(s string) []byte {
	sum := sha256.Sum256([]byte(s))

	return sum[:]
}
