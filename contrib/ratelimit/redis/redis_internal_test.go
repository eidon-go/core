package redis

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/eidon-go/core/contrib/ratelimit"
)

type fakeTelemetry struct{ provider metric.MeterProvider }

func (f fakeTelemetry) MeterProvider() metric.MeterProvider { return f.provider }

func newTestClient(t *testing.T) goredis.UniversalClient {
	t.Helper()

	client := goredis.NewClient(&goredis.Options{Addr: miniredis.RunT(t).Addr()})

	t.Cleanup(func() { _ = client.Close() })

	return client
}

func TestNewAppliesDefaults(t *testing.T) {
	t.Parallel()

	limiter, err := New(newTestClient(t), Config{Prefix: "test", Timeout: 0})
	require.NoError(t, err)
	assert.Equal(t, DefaultTimeout, limiter.cfg.Timeout)

	limiter, err = New(newTestClient(t), Config{Prefix: "test", Timeout: -1})
	require.NoError(t, err)
	assert.Equal(t, time.Duration(-1), limiter.cfg.Timeout, "a negative timeout means none")

	_, err = limiter.Allow(t.Context(), "login", "a@example.com", ratelimit.PerMinute(5))
	require.NoError(t, err, "works without a timeout")
}

func TestNewRejectsAnInvalidConfig(t *testing.T) {
	t.Parallel()

	_, err := New(newTestClient(t), Config{Prefix: "", Timeout: 0})
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestOptions(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()

	o := newOptions([]Option{WithTelemetry(fakeTelemetry{provider: provider})})
	assert.Equal(t, provider, o.meterProvider)

	o = newOptions([]Option{WithMeterProvider(provider), WithMeterProvider(nil), WithTelemetry(nil)})
	assert.Equal(t, provider, o.meterProvider)
}

func TestLimiterValidatesBeforeTheStore(t *testing.T) {
	t.Parallel()

	limiter, err := New(newTestClient(t), Config{Prefix: "test", Timeout: 0})
	require.NoError(t, err)

	ctx := t.Context()
	limit := ratelimit.PerMinute(5)

	_, err = limiter.AllowN(ctx, "login", "a@example.com", limit, 6)
	require.ErrorIs(t, err, ratelimit.ErrInvalidLimit)
	require.ErrorContains(t, err, "ratelimit/redis: ")

	_, err = limiter.Peek(ctx, "login", "", limit)
	require.ErrorIs(t, err, ratelimit.ErrInvalidKey)

	require.ErrorIs(t, limiter.Reset(ctx, "", "a@example.com"), ratelimit.ErrInvalidKey)
}

func TestMetrics(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	srv := miniredis.RunT(t)

	client := goredis.NewClient(&goredis.Options{Addr: srv.Addr(), MaxRetries: -1})

	t.Cleanup(func() { _ = client.Close() })

	limiter, err := New(client, Config{Prefix: "test", Timeout: 0},
		WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	require.NoError(t, err)

	ctx := t.Context()

	for range 2 {
		_, err = limiter.Allow(ctx, "login", "a@example.com", ratelimit.PerHour(1))
		require.NoError(t, err)
	}

	srv.Close()

	_, err = limiter.Allow(ctx, "login", "a@example.com", ratelimit.PerHour(1))
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))

	decisions := map[string]int64{}

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, point := range sum.DataPoints {
					result, _ := point.Attributes.Value(attribute.Key("ratelimit.result"))
					rule, _ := point.Attributes.Value(attribute.Key("ratelimit.rule"))
					assert.Equal(t, "login", rule.AsString())

					decisions[result.AsString()] += point.Value
				}
			}
		}
	}

	assert.Equal(t, map[string]int64{"allowed": 1, "limited": 1, "error": 1}, decisions)
}
