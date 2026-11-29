package ratelimit

import (
	"context"
	"crypto/sha256"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// manualClock is a clock the test moves; the shared one in limitertest
// imports this package.
type manualClock struct{ now time.Time }

func (c *manualClock) Now() time.Time          { return c.now }
func (c *manualClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

type fakeTelemetry struct{ provider metric.MeterProvider }

func (f fakeTelemetry) MeterProvider() metric.MeterProvider { return f.provider }

func TestOptions(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()
	fixed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	tests := []struct {
		name  string
		opts  []Option
		check func(*testing.T, options)
	}{
		{
			name: "defaults",
			check: func(t *testing.T, o options) {
				t.Helper()
				assert.NotNil(t, o.meterProvider)
				assert.NotNil(t, o.now)
			},
		},
		{
			name: "meter provider",
			opts: []Option{WithMeterProvider(provider)},
			check: func(t *testing.T, o options) {
				t.Helper()
				assert.Equal(t, provider, o.meterProvider)
			},
		},
		{
			name: "telemetry",
			opts: []Option{WithTelemetry(fakeTelemetry{provider: provider})},
			check: func(t *testing.T, o options) {
				t.Helper()
				assert.Equal(t, provider, o.meterProvider)
			},
		},
		{
			name: "clock",
			opts: []Option{WithClock(func() time.Time { return fixed })},
			check: func(t *testing.T, o options) {
				t.Helper()
				assert.Equal(t, fixed, o.now())
			},
		},
		{
			name: "nils are ignored",
			opts: []Option{WithMeterProvider(provider), WithMeterProvider(nil), WithTelemetry(nil), WithClock(nil)},
			check: func(t *testing.T, o options) {
				t.Helper()
				assert.Equal(t, provider, o.meterProvider)
				assert.NotNil(t, o.now)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.check(t, newOptions(tt.opts))
		})
	}
}

func TestMemorySweepsSubjectsBackToTheirBurst(t *testing.T) {
	t.Parallel()

	clock := &manualClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	m := NewMemory(WithClock(clock.Now))
	limit := PerSecond(1)

	for i := range minSweep - 1 {
		_, err := m.Allow(t.Context(), "login", "client-"+strconv.Itoa(i), limit)
		require.NoError(t, err)
	}

	clock.Advance(time.Second) // every subject is back to its burst

	_, err := m.Allow(t.Context(), "login", "fresh", limit)
	require.NoError(t, err)

	m.mu.Lock()
	defer m.mu.Unlock()

	assert.Len(t, m.state, 1, "the sweep at minSweep entries keeps only the active subject")
	assert.Equal(t, minSweep, m.sweepAt)
}

func TestMemorySweepsWithoutNewSubjects(t *testing.T) {
	t.Parallel()

	clock := &manualClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	m := NewMemory(WithClock(clock.Now))
	limit := PerSecond(1)

	for i := range 10 {
		_, err := m.Allow(t.Context(), "login", "client-"+strconv.Itoa(i), limit)
		require.NoError(t, err)
	}

	clock.Advance(time.Second) // the ten are back to their burst

	for range minSweep {
		clock.Advance(time.Second)

		_, err := m.Allow(t.Context(), "login", "busy", limit) // one subject, no new entries
		require.NoError(t, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	assert.Len(t, m.state, 1, "swept after as many calls, though the entries never doubled")
	assert.Less(t, m.calls, minSweep, "the count restarted at the sweep")
}

func TestMemoryKeepsNoPlainSubject(t *testing.T) {
	t.Parallel()

	m := NewMemory()

	_, err := m.Allow(t.Context(), "login", "a@example.com", PerSecond(1))
	require.NoError(t, err)

	m.mu.Lock()
	defer m.mu.Unlock()

	for key := range m.state {
		assert.Equal(t, "login", key.rule)
		assert.Equal(t, sha256.Sum256([]byte("a@example.com")), key.subject)
	}
}

func TestMemoryPeekAndRejectionsStoreNothing(t *testing.T) {
	t.Parallel()

	m := NewMemory()

	_, err := m.Peek(t.Context(), "login", "a@example.com", PerSecond(1))
	require.NoError(t, err)

	m.mu.Lock()
	assert.Empty(t, m.state, "Peek")
	m.mu.Unlock()

	_, err = m.Allow(t.Context(), "login", "a@example.com", PerSecond(1))
	require.NoError(t, err)

	_, err = m.Allow(t.Context(), "login", "a@example.com", PerSecond(1))
	require.NoError(t, err)

	require.NoError(t, m.Reset(t.Context(), "login", "a@example.com"))

	m.mu.Lock()
	assert.Empty(t, m.state, "Reset")
	m.mu.Unlock()
}

func TestMemoryMetrics(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	m := NewMemory(WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	ctx := t.Context()

	for range 3 {
		_, err := m.Allow(ctx, "login", "a@example.com", PerHour(2))
		require.NoError(t, err)
	}

	_, err := m.Peek(ctx, "login", "a@example.com", PerHour(2))
	require.NoError(t, err)

	decisions, durations := collect(ctx, t, reader)
	assert.Equal(t, map[string]int64{"allowed": 2, "limited": 1}, decisions, "Peek decides nothing")
	assert.Equal(t, uint64(4), durations, "every store call")
}

// collect returns the ratelimit.decisions sums by result and the number of
// ratelimit.duration samples.
func collect(ctx context.Context, t *testing.T, reader *sdkmetric.ManualReader) (map[string]int64, uint64) {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))

	decisions := map[string]int64{}

	var durations uint64

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch agg := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, point := range agg.DataPoints {
					result, _ := point.Attributes.Value(attribute.Key("ratelimit.result"))
					decisions[result.AsString()] += point.Value
				}
			case metricdata.Histogram[float64]:
				for _, point := range agg.DataPoints {
					durations += point.Count
				}
			}
		}
	}

	return decisions, durations
}
