package etcd_test

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/eidon-go/core/contrib/config/etcd"
)

func TestConfig_Validate(t *testing.T) {
	t.Parallel()

	valid := etcd.Config{Endpoints: []string{"localhost:2379"}}

	tests := []struct {
		name    string
		mutate  func(*etcd.Config)
		wantErr []string
	}{
		{name: "valid", mutate: func(*etcd.Config) {}},
		{
			name:   "credentials",
			mutate: func(c *etcd.Config) { c.Username, c.Password = "u", "p" },
		},
		{
			name:   "negative keepalive time disables keepalive",
			mutate: func(c *etcd.Config) { c.DialKeepAliveTime = -1 },
		},
		{
			name:    "no endpoints",
			mutate:  func(c *etcd.Config) { c.Endpoints = nil },
			wantErr: []string{"Endpoints is empty"},
		},
		{
			name:    "username without password",
			mutate:  func(c *etcd.Config) { c.Username = "u" },
			wantErr: []string{"Username and Password must be set together"},
		},
		{
			name: "every problem at once",
			mutate: func(c *etcd.Config) {
				c.Endpoints = []string{"a:1", " "}
				c.Password = "p"
				c.DialTimeout = -1
				c.DialKeepAliveTimeout = -1
				c.AutoSyncInterval = -1
			},
			wantErr: []string{
				"Endpoints[1] is empty",
				"Username and Password must be set together",
				"DialTimeout is negative",
				"DialKeepAliveTimeout is negative",
				"AutoSyncInterval is negative",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := valid
			cfg.Endpoints = append([]string(nil), valid.Endpoints...)
			tt.mutate(&cfg)

			err := cfg.Validate()
			if len(tt.wantErr) == 0 {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, etcd.ErrInvalidConfig)

			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestNew_InvalidConfig(t *testing.T) {
	t.Parallel()

	kv, err := etcd.New(etcd.Config{})
	require.ErrorIs(t, err, etcd.ErrInvalidConfig)
	assert.Nil(t, kv)
}

func TestNew_TLSWithPlainEndpoint(t *testing.T) {
	t.Parallel()

	_, err := etcd.New(etcd.Config{Endpoints: []string{"https://a:2379", "HTTP://b:2379"}},
		etcd.WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}))
	require.ErrorIs(t, err, etcd.ErrInvalidConfig)
	assert.Contains(t, err.Error(), `"HTTP://b:2379"`)
}

func TestKV_Zero(t *testing.T) {
	t.Parallel()

	var kv etcd.KV

	_, err := kv.Get(t.Context(), "/k")
	require.ErrorIs(t, err, etcd.ErrNoClient)

	ev := <-kv.Watch(t.Context(), "/k")
	require.ErrorIs(t, ev.Err, etcd.ErrNoClient)
	require.NoError(t, kv.Close())
}

// With credentials the client authenticates when it is created; New must
// still return at once, and the first read reports the failure.
func TestNew_CredentialsDoNoIO(t *testing.T) {
	t.Parallel()

	built := false

	kv, err := etcd.New(etcd.Config{
		Endpoints:   []string{"127.0.0.1:1"},
		Username:    "app",
		Password:    "secret",
		DialTimeout: 100 * time.Millisecond,
	}, etcd.WithClientConfig(func(*clientv3.Config) { built = true }))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	assert.True(t, built, "the client config is built by New")

	_, err = kv.Get(t.Context(), "/k")
	require.ErrorContains(t, err, `etcd: get "/k"`)
}

func TestNew_BuildsClientConfig(t *testing.T) {
	t.Parallel()

	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS13}

	tests := []struct {
		name  string
		cfg   etcd.Config
		check func(t *testing.T, c clientv3.Config)
	}{
		{
			name: "defaults",
			cfg:  etcd.Config{Endpoints: []string{"127.0.0.1:1"}},
			check: func(t *testing.T, c clientv3.Config) {
				t.Helper()
				assert.Equal(t, []string{"127.0.0.1:1"}, c.Endpoints)
				assert.Equal(t, etcd.DefaultDialTimeout, c.DialTimeout)
				assert.Equal(t, etcd.DefaultDialKeepAliveTime, c.DialKeepAliveTime)
				assert.Equal(t, etcd.DefaultDialKeepAliveTimeout, c.DialKeepAliveTimeout)
				assert.Same(t, tlsConfig, c.TLS)
				assert.NotNil(t, c.Logger)
				assert.Len(t, c.DialOptions, 1, "the OpenTelemetry stats handler")
			},
		},
		{
			name: "explicit values",
			cfg: etcd.Config{
				Endpoints:            []string{"127.0.0.1:1", "127.0.0.1:2"},
				DialTimeout:          time.Second,
				DialKeepAliveTime:    -1,
				DialKeepAliveTimeout: 3 * time.Second,
				AutoSyncInterval:     time.Minute,
			},
			check: func(t *testing.T, c clientv3.Config) {
				t.Helper()
				assert.Equal(t, time.Second, c.DialTimeout)
				assert.Zero(t, c.DialKeepAliveTime, "negative disables keepalive")
				assert.Equal(t, 3*time.Second, c.DialKeepAliveTimeout)
				assert.Equal(t, time.Minute, c.AutoSyncInterval)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got clientv3.Config

			// New does no network I/O without credentials: an unreachable
			// endpoint is fine.
			kv, err := etcd.New(tt.cfg,
				etcd.WithTLSConfig(tlsConfig),
				etcd.WithClientConfig(nil),
				etcd.WithClientConfig(func(c *clientv3.Config) { c.MaxCallRecvMsgSize = 1 << 20 }),
				etcd.WithClientConfig(func(c *clientv3.Config) { got = *c }),
			)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, kv.Close()) })

			assert.Equal(t, 1<<20, got.MaxCallRecvMsgSize, "client config funcs run in order")
			tt.check(t, got)
		})
	}
}

// WithMetadata reaches the server on reads (unary) and watches (streams).
func TestNew_SendsMetadata(t *testing.T) {
	t.Parallel()

	srv := newMetadataRecorder(t)

	var built clientv3.Config

	kv, err := etcd.New(etcd.Config{Endpoints: []string{srv.addr}},
		etcd.WithMetadata(map[string]string{"X-Client-Name": "draft", "x-client-pod": ""}),
		etcd.WithMetadata(map[string]string{"x-client-name": "svc", "x-client-version": "1.2.3"}),
		etcd.WithMetadata(map[string]string{"x-client-version": ""}), // does not remove 1.2.3
		etcd.WithClientConfig(func(c *clientv3.Config) { built = *c }),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	_, err = kv.Get(t.Context(), "/k")
	require.Error(t, err)

	// A watch opens a stream; drive it with a client built from the same config.
	cli, err := clientv3.New(built)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cli.Close()) })

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	_ = cli.Watch(ctx, "/k")

	for _, method := range []string{"/etcdserverpb.KV/Range", "/etcdserverpb.Watch/Watch"} {
		var md metadata.MD

		require.Eventually(t, func() bool {
			md = srv.get(method)

			return md != nil
		}, 5*time.Second, 10*time.Millisecond, method)

		assert.Equal(t, []string{"svc"}, md.Get("x-client-name"), method)
		assert.Equal(t, []string{"1.2.3"}, md.Get("x-client-version"), method)
		assert.Empty(t, md.Get("x-client-pod"), "%s: empty values are skipped", method)
	}
}

// A pair gRPC would reject on every call fails New instead.
func TestNew_InvalidMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		pairs map[string]string
	}{
		{name: "empty key", pairs: map[string]string{"": "v"}},
		{name: "illegal key character", pairs: map[string]string{"x client": "v"}},
		{name: "grpc prefix", pairs: map[string]string{"grpc-timeout": "1S"}},
		{name: "reserved header", pairs: map[string]string{"User-Agent": "svc"}},
		{name: "pseudo header", pairs: map[string]string{":authority": "svc"}},
		{name: "non-printable value", pairs: map[string]string{"x-client-name": "a\nb"}},
		{name: "non-ASCII value", pairs: map[string]string{"x-client-name": "сервис"}},
		{name: "keys differ only in case", pairs: map[string]string{"X-A": "1", "x-a": "2"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := etcd.New(etcd.Config{Endpoints: []string{"127.0.0.1:2379"}}, etcd.WithMetadata(tt.pairs))
			require.ErrorIs(t, err, etcd.ErrInvalidMetadata)
		})
	}

	// A -bin key carries any bytes: gRPC base64-encodes the value.
	kv, err := etcd.New(etcd.Config{Endpoints: []string{"127.0.0.1:2379"}},
		etcd.WithMetadata(map[string]string{"x-token-bin": "\x00\xff"}))
	require.NoError(t, err)
	require.NoError(t, kv.Close())
}

// metadataRecorder is a gRPC server that answers every method with
// Unimplemented and keeps the incoming metadata of the first call per method.
type metadataRecorder struct {
	addr string
	mu   sync.Mutex
	md   map[string]metadata.MD
}

func newMetadataRecorder(t *testing.T) *metadataRecorder {
	t.Helper()

	lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	r := &metadataRecorder{addr: lis.Addr().String(), md: map[string]metadata.MD{}}

	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		md, _ := metadata.FromIncomingContext(stream.Context())

		r.mu.Lock()
		if _, ok := r.md[method]; !ok {
			r.md[method] = md
		}
		r.mu.Unlock()

		return status.Error(grpccodes.Unimplemented, "metadata recorder")
	}))

	go func() { _ = srv.Serve(lis) }()

	t.Cleanup(srv.Stop)

	return r
}

func (r *metadataRecorder) get(method string) metadata.MD {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.md[method]
}

func TestNew_UnreachableGetHonorsContext(t *testing.T) {
	t.Parallel()

	kv, err := etcd.New(etcd.Config{Endpoints: []string{"127.0.0.1:1"}})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	_, err = kv.Get(ctx, "/k")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `etcd: get "/k"`)
}

// Every etcd call is traced with the configured provider — here a read that
// fails because the cluster is unreachable.
func TestNew_TracesCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts func(tp trace.TracerProvider) []etcd.Option
	}{
		{"WithTracerProvider", func(tp trace.TracerProvider) []etcd.Option {
			return []etcd.Option{etcd.WithTracerProvider(tp)}
		}},
		{"WithTelemetry", func(tp trace.TracerProvider) []etcd.Option {
			return []etcd.Option{etcd.WithTelemetry(nil), etcd.WithTelemetry(telemetry{tp: tp})}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			kv, err := etcd.New(etcd.Config{Endpoints: []string{"127.0.0.1:1"}}, tt.opts(tp)...)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, kv.Close()) })

			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()

			_, err = kv.Get(ctx, "/k")
			require.Error(t, err)

			spans := recorder.Ended()
			require.NotEmpty(t, spans)
			assert.Equal(t, "etcdserverpb.KV/Range", spans[0].Name())
			assert.Equal(t, codes.Error, spans[0].Status().Code)
		})
	}
}

// telemetry stands in for the Provider of the otel module.
type telemetry struct{ tp trace.TracerProvider }

func (t telemetry) TracerProvider() trace.TracerProvider { return t.tp }

func (telemetry) MeterProvider() metric.MeterProvider { return noop.NewMeterProvider() }

func (telemetry) Propagators() propagation.TextMapPropagator { return propagation.TraceContext{} }

func TestNewFromClient(t *testing.T) {
	t.Parallel()

	_, err := etcd.NewFromClient(nil)
	require.ErrorIs(t, err, etcd.ErrNilClient)

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}})
	require.NoError(t, err)

	kv, err := etcd.NewFromClient(cli)
	require.NoError(t, err)
	require.NoError(t, kv.Close())

	// The client stays the caller's: it is still open.
	require.NoError(t, cli.Ctx().Err())

	_ = cli.Close() // reports its own cancellation
}
