package middleware

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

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

var errInstrument = errors.New("instrument rejected")

type failingProvider struct{ noop.MeterProvider }

func (failingProvider) Meter(string, ...metric.MeterOption) metric.Meter { return failingMeter{} }

type failingMeter struct{ noop.Meter }

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errInstrument
}

func TestNewSurvivesAFailedInstrument(t *testing.T) {
	t.Parallel()

	_, err := New(ratelimit.NewMemory(), func() *Rules { return nil }, WithMeterProvider(failingProvider{}))
	require.NoError(t, err)
}

func TestPolicyOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		limit          ratelimit.Limit
		quota, windows int
	}{
		{limit: ratelimit.PerMinute(30), quota: 30, windows: 60},
		{limit: ratelimit.Limit{Rate: 10, Period: 1500 * time.Millisecond}, quota: 10, windows: 2},
		{limit: ratelimit.Limit{Rate: 10, Period: 500 * time.Millisecond}, quota: 20, windows: 1},
		{limit: ratelimit.Limit{Rate: 1, Period: 3 * time.Second / 2}, quota: 1, windows: 2},
	}

	for _, tt := range tests {
		quota, window := policyOf(tt.limit)
		assert.Equal(t, tt.quota, quota, tt.limit)
		assert.Equal(t, tt.windows, window, tt.limit)
	}
}

func TestSFString(t *testing.T) {
	t.Parallel()

	assert.Equal(t, `"/pkg.v1.Svc/Get"`, sfString("/pkg.v1.Svc/Get"))
	assert.Equal(t, `"a\"b\\c"`, sfString(`a"b\c`))
	assert.Equal(t, `"caf? ?"`, sfString("café \t"))
}

func TestLogThrottle(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	logs := newLogThrottle(slog.New(slog.NewTextHandler(&buf, nil)))
	logs.now = func() time.Time { return now }

	for range 5 {
		logs.log(t.Context(), slog.LevelError, "default", kindStoreError, "store unavailable")
	}

	logs.log(t.Context(), slog.LevelError, "default", kindInvalidLimit, "invalid")
	logs.log(t.Context(), slog.LevelError, "other", kindStoreError, "store unavailable")

	now = now.Add(logInterval)

	logs.log(t.Context(), slog.LevelError, "default", kindStoreError, "store unavailable")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	require.Len(t, lines, 4, "one entry per rule and kind per interval")
	assert.Contains(t, lines[0], "suppressed=0")
	assert.Contains(t, lines[3], "suppressed=4", "the next entry tells what was skipped")
}

func TestCompile(t *testing.T) {
	t.Parallel()

	assert.Nil(t, compile(nil, "x"))

	c := compile(&Rules{
		Enabled: true,
		Routes: []Route{
			{Path: "/a/", Rule: Rule{Limit: ratelimit.PerMinute(1)}},
			{Path: "/a/b/", Rule: Rule{Limit: ratelimit.PerMinute(1)}},
		},
	}, "")

	matched := c.match("/a/b/c")
	require.Len(t, matched, 1, "no Default")
	assert.Equal(t, "/a/b/", matched[0].name, "the longest prefix")
	assert.Empty(t, c.match("/z"))
}
