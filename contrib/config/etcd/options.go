package etcd

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/eidon-go/core/contrib/config/etcd/internal/propagator"
)

// Option configures New.
type Option func(*options)

// DefaultClientLogLevel is the lowest level of the etcd client's own log
// messages that reach the logger. The client logs every retry of a request
// at Warn while the cluster is unreachable; config already reports failed
// reads and watches, so the default keeps only errors.
const DefaultClientLogLevel = slog.LevelError

type options struct {
	logger         *slog.Logger
	clientLogLevel slog.Leveler
	tlsConfig      *tls.Config
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	propagators    propagation.TextMapPropagator
	clientFuncs    []func(*clientv3.Config)
	metadata       map[string]string
	metadataErrs   []error
}

func newOptions(opts []Option) options {
	var o options

	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	if o.logger == nil {
		o.logger = slog.Default()
	}

	if o.clientLogLevel == nil {
		o.clientLogLevel = DefaultClientLogLevel
	}

	if o.tracerProvider == nil {
		o.tracerProvider = otel.GetTracerProvider()
	}

	if o.meterProvider == nil {
		o.meterProvider = otel.GetMeterProvider()
	}

	if o.propagators == nil {
		o.propagators = propagator.Default()
	}

	return o
}

// WithLogger sets the logger that receives the etcd client's own log
// messages (connection retries, endpoint changes), with the attribute
// component=etcd. Default: slog.Default() at New time.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) { o.logger = l }
}

// WithClientLogLevel sets the lowest level of the etcd client's own messages
// that are passed to the logger, e.g. slog.LevelWarn to see its retries. The
// logger's handler filters as well. Default: DefaultClientLogLevel.
func WithClientLogLevel(level slog.Leveler) Option {
	return func(o *options) { o.clientLogLevel = level }
}

// WithTLSConfig enables TLS (and client certificates, if the config has
// them) for the connections to the cluster. New rejects http:// endpoints
// with it. Default: plain TCP, unless the first endpoint uses the https
// scheme (clientv3 picks the credentials for every endpoint from the first
// one's scheme).
func WithTLSConfig(c *tls.Config) Option {
	return func(o *options) { o.tlsConfig = c }
}

// WithTracerProvider sets the tracer provider for the spans of the etcd gRPC
// calls (reads, watch streams). Default: the global provider at New time —
// it forwards to a provider set later with otel.SetTracerProvider, so the
// KV may be built before telemetry is configured (from the configuration
// it reads). Pass a noop provider to disable tracing.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) { o.tracerProvider = tp }
}

// WithMeterProvider sets the meter provider for the metrics of the etcd gRPC
// calls. Default: the global provider at New time (forwarding, like the
// tracer provider). Pass a noop provider to disable metrics.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *options) { o.meterProvider = mp }
}

// WithPropagators sets the propagators that inject the trace context into
// the etcd gRPC calls. Default: the global propagators once
// otel.SetTextMapPropagator is called (the otel module's Provider.SetGlobal
// does it), also after New, and W3C Trace Context and Baggage until then.
// A global propagator without fields counts as unset; to switch propagation
// off, pass WithPropagators(propagation.NewCompositeTextMapPropagator()).
func WithPropagators(p propagation.TextMapPropagator) Option {
	return func(o *options) { o.propagators = p }
}

// Telemetry is the set of OpenTelemetry providers the KV instruments with.
// The Provider of github.com/eidon-go/core/contrib/otel implements it.
type Telemetry interface {
	TracerProvider() trace.TracerProvider
	MeterProvider() metric.MeterProvider
	Propagators() propagation.TextMapPropagator
}

// WithTelemetry sets the tracer provider, the meter provider and the
// propagators from telemetry — the way to use an otel Provider that is not installed
// as the global one. WithTracerProvider alone keeps the default propagators
// (see WithPropagators). Options apply in order, so a WithTracerProvider,
// WithMeterProvider or WithPropagators after it replaces one of the three. A
// nil telemetry is ignored.
func WithTelemetry(telemetry Telemetry) Option {
	return func(o *options) {
		if telemetry == nil {
			return
		}

		o.tracerProvider = telemetry.TracerProvider()
		o.meterProvider = telemetry.MeterProvider()
		o.propagators = telemetry.Propagators()
	}
}

// WithClientConfig changes the clientv3.Config built from Config just before
// the client is created, for settings this package does not expose (message
// size limits, gRPC dial options, retry backoff). The functions run in
// order. DialOptions already holds the OpenTelemetry stats handler: append
// to it rather than replace it. With WithMetadata it also holds the
// interceptors that add the metadata, which a replaced slice drops. Keep
// DialTimeout positive when Config has credentials: it bounds the
// authentication, and clientv3 does not bound it otherwise.
func WithClientConfig(f func(*clientv3.Config)) Option {
	return func(o *options) {
		if f != nil {
			o.clientFuncs = append(o.clientFuncs, f)
		}
	}
}

// WithMetadata adds gRPC metadata to every call the client makes, reads and
// watches alike, for example to tell the server who the client is. Keys are
// lower-cased (gRPC requires it); a pair with an empty value is skipped, so
// values read from the environment can be passed as they are. Several calls
// merge, and a later non-empty value for the same key wins; an empty one
// does not remove a value set before.
//
// New returns an error wrapping ErrInvalidMetadata for a pair gRPC would
// reject: a key outside [0-9a-z-_.] once lower-cased, a key reserved by
// gRPC (grpc-*, content-type, user-agent, te), a value with characters
// outside printable ASCII unless the key ends in -bin, or two keys of one
// call that differ only in case.
func WithMetadata(pairs map[string]string) Option {
	return func(o *options) {
		given := make(map[string]string, len(pairs)) // lower-cased key -> key as given

		for _, k := range slices.Sorted(maps.Keys(pairs)) {
			v := pairs[k]
			if v == "" {
				continue
			}

			key := strings.ToLower(k)
			if prev, ok := given[key]; ok {
				o.metadataErrs = append(o.metadataErrs,
					fmt.Errorf("%w: keys %q and %q differ only in case", ErrInvalidMetadata, prev, k))

				continue
			}

			given[key] = k

			if err := validateMetadata(key, v); err != nil {
				o.metadataErrs = append(o.metadataErrs, err)

				continue
			}

			if o.metadata == nil {
				o.metadata = make(map[string]string, len(pairs))
			}

			o.metadata[key] = v
		}
	}
}
