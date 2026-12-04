package pgx

import (
	"errors"
	"sync"

	"go.opentelemetry.io/otel/metric"
)

// statsMeterProvider is the MeterProvider a DB hands to otelpgx.RecordStats.
// It keeps the registrations of the callbacks otelpgx registers, which
// RecordStats discards, so that Shutdown can unregister them: otherwise the
// MeterProvider keeps reading the stats of a closed pool (and keeps the pool
// reachable) for as long as it lives.
type statsMeterProvider struct {
	metric.MeterProvider

	mu   sync.Mutex
	regs []metric.Registration
}

func newStatsMeterProvider(provider metric.MeterProvider) *statsMeterProvider {
	return &statsMeterProvider{MeterProvider: provider} //nolint:exhaustruct_v5 // no registrations yet
}

// Meter implements metric.MeterProvider.
func (p *statsMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return statsMeter{Meter: p.MeterProvider.Meter(name, opts...), provider: p}
}

// unregister unregisters every callback registered so far.
func (p *statsMeterProvider) unregister() error {
	p.mu.Lock()
	regs := p.regs
	p.regs = nil
	p.mu.Unlock()

	errs := make([]error, 0, len(regs))
	for _, reg := range regs {
		errs = append(errs, reg.Unregister())
	}

	return errors.Join(errs...)
}

func (p *statsMeterProvider) add(reg metric.Registration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.regs = append(p.regs, reg)
}

// statsMeter records the registrations of its callbacks in its provider.
type statsMeter struct {
	metric.Meter

	provider *statsMeterProvider
}

// RegisterCallback implements metric.Meter.
func (m statsMeter) RegisterCallback(f metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	reg, err := m.Meter.RegisterCallback(f, instruments...)
	if err != nil {
		return nil, err //nolint:wrapcheck // otelpgx wraps it
	}

	m.provider.add(reg)

	return reg, nil
}
