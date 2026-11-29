package telemetry_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/eidon-go/core/contrib/ratelimit/internal/telemetry"
)

var errInstrument = errors.New("instrument rejected")

// failingProvider creates no instrument.
type failingProvider struct{ noop.MeterProvider }

func (failingProvider) Meter(string, ...metric.MeterOption) metric.Meter { return failingMeter{} }

type failingMeter struct{ noop.Meter }

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errInstrument
}

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errInstrument
}

func TestFailedInstrumentsAreNoops(t *testing.T) {
	t.Parallel()

	m := telemetry.NewMetrics(failingProvider{})

	assert.NotPanics(t, func() {
		m.Record(t.Context(), "login", time.Now(), true, telemetry.ResultAllowed)
	})
}
