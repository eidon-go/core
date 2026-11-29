package redis_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/limitertest"
	rlredis "github.com/eidon-go/core/contrib/ratelimit/redis"
)

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prefix  string
		wantErr bool
	}{
		{name: "service and environment", prefix: "prod:billing"},
		{name: "required", prefix: "", wantErr: true},
		{name: "trailing colon", prefix: "prod:", wantErr: true},
		{name: "hash tag", prefix: "{prod}", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := rlredis.Config{Prefix: tt.prefix, Timeout: 0}.Validate()
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, rlredis.ErrInvalidConfig)
		})
	}
}

func TestNewRejectsNilClient(t *testing.T) {
	t.Parallel()

	_, err := rlredis.New(nil, rlredis.Config{Prefix: "test", Timeout: 0})
	require.ErrorIs(t, err, rlredis.ErrInvalidConfig)
}

// newMini returns a limiter on a miniredis whose clock (TIME) is clock.
func newMini(t *testing.T, clock *limitertest.Clock) (*rlredis.Limiter, *miniredis.Miniredis) {
	t.Helper()

	srv := miniredis.RunT(t)
	srv.SetTime(clock.Now())

	client := goredis.NewClient(&goredis.Options{Addr: srv.Addr()})

	t.Cleanup(func() { _ = client.Close() })

	limiter, err := rlredis.New(client, rlredis.Config{Prefix: "test", Timeout: 0})
	require.NoError(t, err)

	return limiter, srv
}

func TestLimiter(t *testing.T) {
	t.Parallel()

	limitertest.Run(t, func(t *testing.T) (ratelimit.Limiter, func(time.Duration)) {
		t.Helper()

		clock := limitertest.NewClock()
		limiter, srv := newMini(t, clock)

		return limiter, func(d time.Duration) {
			clock.Advance(d)
			srv.SetTime(clock.Now())
		}
	})
}

func TestKeyLayoutAndExpiry(t *testing.T) {
	t.Parallel()

	limiter, srv := newMini(t, limitertest.NewClock())

	_, err := limiter.AllowN(t.Context(), "login", "a@example.com", ratelimit.PerMinute(60), 3)
	require.NoError(t, err)

	sum := sha256.Sum256([]byte("a@example.com"))
	key := "test:{" + hex.EncodeToString(sum[:]) + "}:login"

	assert.Equal(t, []string{key}, srv.Keys(), "the subject is hashed, the hash is the cluster hash tag")
	assert.Equal(t, 3*time.Second, srv.TTL(key), "the key lives until the subject is back to its burst")

	_, err = limiter.Peek(t.Context(), "login", "b@example.com", ratelimit.PerMinute(60))
	require.NoError(t, err)
	assert.Len(t, srv.Keys(), 1, "Peek writes nothing")

	require.NoError(t, limiter.Reset(t.Context(), "login", "a@example.com"))
	assert.Empty(t, srv.Keys())
}

func TestStoreFailuresAreUnavailable(t *testing.T) {
	t.Parallel()

	limiter, srv := newMini(t, limitertest.NewClock())
	srv.Close()

	_, err := limiter.Allow(t.Context(), "login", "a@example.com", ratelimit.PerMinute(5))
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)

	_, err = limiter.Peek(t.Context(), "login", "a@example.com", ratelimit.PerMinute(5))
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)

	require.ErrorIs(t, limiter.Reset(t.Context(), "login", "a@example.com"), ratelimit.ErrUnavailable)
}

func TestTimeoutBoundsAHangingStore(t *testing.T) {
	t.Parallel()

	// A server that accepts and never answers.
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	conns := make(chan net.Conn, 16)
	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}

			conns <- conn // held open, never answered
		}
	}()

	t.Cleanup(func() {
		_ = lis.Close()

		<-done
		close(conns)

		for conn := range conns {
			_ = conn.Close()
		}
	})

	// ContextTimeoutEnabled: without it go-redis bounds a read by ReadTimeout
	// only (the redis module's Client turns it on).
	client := goredis.NewClient(&goredis.Options{
		Addr: lis.Addr().String(), MaxRetries: -1, ContextTimeoutEnabled: true,
	})

	t.Cleanup(func() { _ = client.Close() })

	limiter, err := rlredis.New(client, rlredis.Config{Prefix: "test", Timeout: 50 * time.Millisecond})
	require.NoError(t, err)

	_, err = limiter.Allow(t.Context(), "login", "a@example.com", ratelimit.PerMinute(5))
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestCanceledContextIsKeptInTheChain(t *testing.T) {
	t.Parallel()

	limiter, _ := newMini(t, limitertest.NewClock())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := limiter.Allow(ctx, "login", "a@example.com", ratelimit.PerMinute(5))
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)
	require.ErrorIs(t, err, context.Canceled, "a client that went away, not an outage")
}
