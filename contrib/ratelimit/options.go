package ratelimit

import (
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Option configures NewMemory. The redis sub-package has its own options.
type Option func(*options)

type options struct {
	meterProvider metric.MeterProvider
	now           func() time.Time
}

func newOptions(opts []Option) options {
	o := options{
		meterProvider: otel.GetMeterProvider(),
		now:           time.Now,
	}

	for _, opt := range opts {
		opt(&o)
	}

	return o
}

// WithMeterProvider sets the meter provider of the decision metrics (default
// the otel global at construction time; a noop provider turns them off).
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(o *options) {
		if provider != nil {
			o.meterProvider = provider
		}
	}
}

// Telemetry is the set of OpenTelemetry providers the instrumentation uses;
// the otel module's Provider satisfies it.
type Telemetry interface {
	MeterProvider() metric.MeterProvider
}

// WithTelemetry sets the meter provider from telemetry. A nil telemetry is
// ignored.
func WithTelemetry(telemetry Telemetry) Option {
	return func(o *options) {
		if telemetry != nil {
			WithMeterProvider(telemetry.MeterProvider())(o)
		}
	}
}

// WithClock sets the clock of the memory limiter (default time.Now), for
// tests. The redis limiter has no such option: it uses the server's clock.
func WithClock(now func() time.Time) Option {
	return func(o *options) {
		if now != nil {
			o.now = now
		}
	}
}
