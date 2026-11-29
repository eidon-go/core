package ratelimit

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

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

func TestMemoryValidCallsReachTheStore(t *testing.T) {
	t.Parallel()

	m := NewMemory()
	limit := PerMinute(5)

	_, err := m.Allow(t.Context(), "login", "a@example.com", limit)
	require.ErrorIs(t, err, errNotImplemented)

	_, err = m.AllowN(t.Context(), "login", "a@example.com", limit, 5)
	require.ErrorIs(t, err, errNotImplemented)

	_, err = m.Peek(t.Context(), "login", "a@example.com", limit)
	require.ErrorIs(t, err, errNotImplemented)

	require.ErrorIs(t, m.Reset(t.Context(), "login", "a@example.com"), errNotImplemented)
}
