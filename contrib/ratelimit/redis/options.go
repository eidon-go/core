package redis

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Option configures New.
type Option func(*options)

type options struct {
	meterProvider metric.MeterProvider
}

func newOptions(opts []Option) options {
	o := options{meterProvider: otel.GetMeterProvider()}

	for _, opt := range opts {
		opt(&o)
	}

	return o
}

// WithMeterProvider sets the meter provider of the decision metrics (default
// the otel global at New time; a noop provider turns them off). A nil
// provider is ignored.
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
