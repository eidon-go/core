package middleware

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/eidon-go/core/contrib/ratelimit"
)

type fakeTelemetry struct{ provider metric.MeterProvider }

func (f fakeTelemetry) MeterProvider() metric.MeterProvider { return f.provider }

func TestOptions(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()
	proxies := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	onLimited := func(http.ResponseWriter, *http.Request, Decision) {}
	subject := func(_ *http.Request, client string) string { return client }

	var buf bytes.Buffer

	o := newOptions([]Option{
		WithName("admin"),
		WithSubject(subject),
		WithTrustedProxies(proxies...),
		WithIPv6Prefix(56),
		WithOnLimited(onLimited),
		WithRateLimitHeaders(true),
		WithLogger(slog.New(slog.NewTextHandler(&buf, nil))),
		WithMeterProvider(provider),
	})

	assert.Equal(t, "admin", o.name)
	assert.NotNil(t, o.subject)
	assert.Equal(t, proxies, o.trustedProxies)
	assert.Equal(t, 56, o.ipv6Bits)
	assert.NotNil(t, o.onLimited)
	assert.True(t, o.headers)
	assert.Equal(t, provider, o.meterProvider)
	require.NoError(t, o.validate())

	o.logger.Info("probe")
	assert.Contains(t, buf.String(), "component=ratelimit", "the logger carries the component")
}

func TestOptionDefaultsAndNils(t *testing.T) {
	t.Parallel()

	provider := noop.NewMeterProvider()

	o := newOptions(nil)
	assert.Equal(t, DefaultIPv6PrefixBits, o.ipv6Bits)
	assert.False(t, o.headers)
	assert.NotNil(t, o.logger)
	assert.NotNil(t, o.meterProvider)

	o = newOptions([]Option{WithTelemetry(fakeTelemetry{provider: provider})})
	assert.Equal(t, provider, o.meterProvider)

	o = newOptions([]Option{WithMeterProvider(provider), WithMeterProvider(nil), WithTelemetry(nil), WithLogger(nil)})
	assert.Equal(t, provider, o.meterProvider)
	assert.NotNil(t, o.logger)
}

func TestValidateReportsEveryOptionProblem(t *testing.T) {
	t.Parallel()

	o := newOptions([]Option{
		WithIPv6Prefix(0),
		WithTrustedProxies(netip.Prefix{}, netip.MustParsePrefix("10.0.0.5/8")),
	})

	err := o.validate()
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "/0 outside 1..128")
	require.ErrorContains(t, err, "trusted proxies[0]: invalid prefix")
	require.ErrorContains(t, err, "trusted proxies[1]: 10.0.0.5/8 has host bits set")
}

func TestDraftPassesRequestsThrough(t *testing.T) {
	t.Parallel()

	limit, err := New(ratelimit.NewMemory(), func() *Rules { return nil })
	require.NoError(t, err)

	handler := limit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNoContent, rec.Code)

	_, ok := ClientIP(req)
	assert.False(t, ok, "not implemented yet")
	assert.Empty(t, ClientSubject(req, DefaultIPv6PrefixBits))
}
