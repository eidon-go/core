package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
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

func TestResentScriptCountsOnce(t *testing.T) {
	t.Parallel()

	srv := miniredis.RunT(t)
	srv.SetTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	client := goredis.NewClient(&goredis.Options{Addr: srv.Addr()})

	t.Cleanup(func() { _ = client.Close() })

	// One per hour with a burst of burst, in µs.
	run := func(key, id string, burst int) []int64 {
		t.Helper()

		reply, err := gcraScript.Run(t.Context(), client, []string{key},
			int64(time.Hour/time.Microsecond), burst, 1, id, recentCalls).Int64Slice()
		require.NoError(t, err)

		return reply
	}

	first := run("single", "call-1", 1)
	assert.Equal(t, int64(1), first[0])

	assert.Equal(t, first, run("single", "call-1", 1), "a resent call gets its own answer, not a denial")
	assert.Equal(t, int64(0), run("single", "call-2", 1)[0], "another call is counted against the hour")
	assert.Equal(t, int64(0), run("single", "", 1)[0], "a Peek sees the hour too")

	// A, B, then A resent: B's commit must not hide A.
	assert.Equal(t, int64(1), run("interleaved", "a", 2)[0])
	assert.Equal(t, int64(1), run("interleaved", "b", 2)[0])
	assert.Equal(t, int64(1), run("interleaved", "a", 2)[0], "A is still recognised after B")
	assert.Equal(t, int64(1), run("interleaved", "b", 2)[0], "and so is B")
	assert.Equal(t, int64(0), run("interleaved", "c", 2)[0], "the burst of two is spent, once each")
}

func TestRecentCallsAreBounded(t *testing.T) {
	t.Parallel()

	srv := miniredis.RunT(t)
	srv.SetTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	client := goredis.NewClient(&goredis.Options{Addr: srv.Addr()})

	t.Cleanup(func() { _ = client.Close() })

	ids := []string{"c1", "c2", "c3", "c4", "c5", "c6"}
	for _, id := range ids {
		_, err := gcraScript.Run(t.Context(), client, []string{"k"},
			int64(time.Hour/time.Microsecond), 100, 1, id, recentCalls).Int64Slice()
		require.NoError(t, err)
	}

	stored, err := client.Get(t.Context(), "k").Result()
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(stored, ":c6,c5,c4,c3"), stored)
}

func TestUnavailableKeepsAPassedDeadline(t *testing.T) {
	t.Parallel()

	errNet := errors.New("i/o timeout")

	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()

	// ctx.Err() may still be nil right at the deadline; the passed deadline is
	// enough.
	err := unavailable(deadlineOnly{ctx}, errNet)
	require.ErrorIs(t, err, ratelimit.ErrUnavailable)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, errNet)

	err = unavailable(t.Context(), errNet)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, context.Canceled)
}

// deadlineOnly is a context whose timer has not fired yet: a deadline, no Err.
type deadlineOnly struct{ context.Context } //nolint:containedctx // a test double of a context

func (deadlineOnly) Err() error { return nil }

func TestMetrics(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	limiter, err := New(newTestClient(t), Config{Prefix: "test", Timeout: 0}, WithMeterProvider(provider))
	require.NoError(t, err)

	ctx := t.Context()

	for range 2 {
		_, err = limiter.Allow(ctx, "login", "a@example.com", ratelimit.PerHour(1))
		require.NoError(t, err)
	}

	// A store that drops every connection, on a listener held until the end of
	// the test: no other test can take its port.
	down := goredis.NewClient(&goredis.Options{
		Addr:       fakeStore(t, func(conn net.Conn) { _ = conn.Close() }),
		MaxRetries: -1,
	})

	t.Cleanup(func() { _ = down.Close() })

	limiter, err = New(down, Config{Prefix: "test", Timeout: 0}, WithMeterProvider(provider))
	require.NoError(t, err)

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

func TestMetricsTellCancellationsFromStoreErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout time.Duration
		// setup returns the store address and the caller's context.
		setup func(t *testing.T) (string, context.Context)
		want  string
	}{
		{
			name: "store down", timeout: time.Hour, want: "error",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				return fakeStore(t, func(conn net.Conn) { _ = conn.Close() }), t.Context()
			},
		},
		{
			name: "limiter timeout", timeout: 20 * time.Millisecond, want: "error",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				return hangingStore(t), t.Context()
			},
		},
		{
			name: "caller deadline expires during the call", timeout: -1, want: "error",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				// A store that hangs past the caller's own deadline is an outage.
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				t.Cleanup(cancel)

				return hangingStore(t), ctx
			},
		},
		{
			name: "caller cancelled before the call", timeout: time.Hour, want: "canceled",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				return hangingStore(t), ctx
			},
		},
		{
			name: "caller deadline passed before the call", timeout: time.Hour, want: "canceled",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				t.Cleanup(cancel)

				return hangingStore(t), ctx
			},
		},
		{
			name: "caller cancelled during the call", timeout: -1, want: "canceled",
			setup: func(t *testing.T) (string, context.Context) {
				t.Helper()

				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				// The store gets the request, the caller cancels, then the
				// store drops the connection: the call fails after the cancel.
				addr := fakeStore(t, func(conn net.Conn) {
					_, _ = conn.Read(make([]byte, 1))

					cancel()

					_ = conn.Close()
				})

				return addr, ctx
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reader := sdkmetric.NewManualReader()

			addr, ctx := tt.setup(t)

			client := goredis.NewClient(&goredis.Options{Addr: addr, MaxRetries: -1, ContextTimeoutEnabled: true})

			t.Cleanup(func() { _ = client.Close() })

			limiter, err := New(client, Config{Prefix: "test", Timeout: tt.timeout},
				WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
			require.NoError(t, err)

			_, err = limiter.Allow(ctx, "login", "a@example.com", ratelimit.PerHour(1))
			require.ErrorIs(t, err, ratelimit.ErrUnavailable)

			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &data))

			results := map[string]int64{}

			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
						for _, point := range sum.DataPoints {
							result, _ := point.Attributes.Value(attribute.Key("ratelimit.result"))
							results[result.AsString()] += point.Value
						}
					}
				}
			}

			assert.Equal(t, map[string]int64{tt.want: 1}, results)
		})
	}
}

// hangingStore returns the address of a server that accepts connections and
// never answers.
func hangingStore(t *testing.T) string {
	t.Helper()

	return fakeStore(t, func(conn net.Conn) { _, _ = io.Copy(io.Discard, conn) })
}

// fakeStore returns the address of a local server that runs handle on every
// connection it accepts. The listener and every connection are closed at the
// end of the test, so its port is not freed while the test still dials it.
func fakeStore(t *testing.T, handle func(net.Conn)) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		conns    []net.Conn
		accept   sync.WaitGroup
		handlers sync.WaitGroup
	)

	accept.Go(func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}

			conns = append(conns, conn) // read only after accept.Wait

			handlers.Go(func() { handle(conn) })
		}
	})

	t.Cleanup(func() {
		_ = lis.Close()

		accept.Wait()

		for _, conn := range conns {
			_ = conn.Close()
		}

		handlers.Wait()
	})

	return lis.Addr().String()
}
