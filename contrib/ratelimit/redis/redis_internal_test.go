package redis

import (
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/eidon-go/core/contrib/ratelimit"
)

type fakeTelemetry struct{ provider metric.MeterProvider }

func (f fakeTelemetry) MeterProvider() metric.MeterProvider { return f.provider }

func newTestLimiter(t *testing.T, cfg Config, opts ...Option) *Limiter {
	t.Helper()

	// No server: New does no I/O, and the draft methods never reach it.
	client := newTestClient(t)

	limiter, err := New(client, cfg, opts...)
	require.NoError(t, err)

	return limiter
}

func newTestClient(t *testing.T) goredis.UniversalClient {
	t.Helper()

	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:0"})

	t.Cleanup(func() { _ = client.Close() })

	return client
}

func TestNewRejectsAnInvalidConfig(t *testing.T) {
	t.Parallel()

	_, err := New(newTestClient(t), Config{Prefix: "", Timeout: 0})
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestNewAppliesDefaultsAndOptions(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()

	limiter := newTestLimiter(t, Config{Prefix: "test", Timeout: 0}, WithMeterProvider(provider))
	assert.Equal(t, DefaultTimeout, limiter.cfg.Timeout)
	assert.Equal(t, provider, limiter.opts.meterProvider)

	limiter = newTestLimiter(t, Config{Prefix: "test", Timeout: -1}, WithTelemetry(fakeTelemetry{provider: provider}))
	assert.Equal(t, time.Duration(-1), limiter.cfg.Timeout, "a negative timeout means none")
	assert.Equal(t, provider, limiter.opts.meterProvider)
}

func TestOptionsIgnoreNil(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()
	o := newOptions([]Option{WithMeterProvider(provider), WithMeterProvider(nil), WithTelemetry(nil)})
	assert.Equal(t, provider, o.meterProvider)
}

func TestLimiterValidatesBeforeTheStore(t *testing.T) {
	t.Parallel()

	limiter := newTestLimiter(t, Config{Prefix: "test", Timeout: 0})
	ctx := t.Context()
	limit := ratelimit.PerMinute(5)

	_, err := limiter.Allow(ctx, "login", "a@example.com", limit)
	require.ErrorIs(t, err, errNotImplemented)

	_, err = limiter.AllowN(ctx, "login", "a@example.com", limit, 6)
	require.ErrorIs(t, err, ratelimit.ErrInvalidLimit)
	require.ErrorContains(t, err, "ratelimit/redis: ")

	_, err = limiter.Peek(ctx, "login", "a@example.com", limit)
	require.ErrorIs(t, err, errNotImplemented)

	_, err = limiter.Peek(ctx, "login", "", limit)
	require.ErrorIs(t, err, ratelimit.ErrInvalidKey)

	require.ErrorIs(t, limiter.Reset(ctx, "login", "a@example.com"), errNotImplemented)
	require.ErrorIs(t, limiter.Reset(ctx, "", "a@example.com"), ratelimit.ErrInvalidKey)
}
