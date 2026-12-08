// Package telemetry holds the metrics shared by the limiters of the module.
package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// ScopeName is the instrumentation scope of every instrument of the module.
const ScopeName = "github.com/eidon-go/core/contrib/ratelimit"

// Attribute keys and values of the metrics.
const (
	RuleKey   = attribute.Key("ratelimit.rule")
	ResultKey = attribute.Key("ratelimit.result")

	ResultAllowed = "allowed"
	ResultLimited = "limited"
	ResultError   = "error"
	// ResultCanceled is a failed call whose caller's context ended: a client
	// that went away, not a store outage.
	ResultCanceled = "canceled"
)

// Metrics are the instruments of a limiter.
type Metrics struct {
	decisions metric.Int64Counter
	duration  metric.Float64Histogram
}

// NewMetrics creates the instruments on provider. An instrument the provider
// fails to create is reported to the otel error handler and replaced by a
// no-op one: metrics never stop a limiter.
func NewMetrics(provider metric.MeterProvider) *Metrics {
	meter := provider.Meter(ScopeName)

	decisions, err := meter.Int64Counter("ratelimit.decisions",
		metric.WithDescription("Rate limit decisions, by rule and result."),
		metric.WithUnit("{decision}"))
	if err != nil {
		otel.Handle(err)

		decisions, _ = noop.NewMeterProvider().Meter(ScopeName).Int64Counter("ratelimit.decisions")
	}

	duration, err := meter.Float64Histogram("ratelimit.duration",
		metric.WithDescription("Duration of a call to the rate limit store."),
		metric.WithUnit("s"))
	if err != nil {
		otel.Handle(err)

		duration, _ = noop.NewMeterProvider().Meter(ScopeName).Float64Histogram("ratelimit.duration")
	}

	return &Metrics{decisions: decisions, duration: duration}
}

// Record records one store call of rule that took since start, and its
// decision when decided is set.
func (m *Metrics) Record(ctx context.Context, rule string, start time.Time, decided bool, result string) {
	rattr := RuleKey.String(rule)

	m.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(rattr))

	if decided {
		m.decisions.Add(ctx, 1, metric.WithAttributes(rattr, ResultKey.String(result)))
	}
}
