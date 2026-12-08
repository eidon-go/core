package middleware_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/limitertest"
	rlmw "github.com/eidon-go/core/contrib/ratelimit/middleware"
)

const client = "203.0.113.7:4000"

// fixture is a middleware on a memory limiter with a manual clock and live
// rules.
type fixture struct {
	limiter *ratelimit.Memory
	clock   *limitertest.Clock
	rules   atomic.Pointer[rlmw.Rules]
	handler http.Handler
	served  atomic.Int64
	logs    *bytes.Buffer
	reader  *sdkmetric.ManualReader
}

func newFixture(t *testing.T, rules *rlmw.Rules, opts ...rlmw.Option) *fixture {
	t.Helper()

	f := &fixture{clock: limitertest.NewClock(), logs: &bytes.Buffer{}, reader: sdkmetric.NewManualReader()}
	f.limiter = ratelimit.NewMemory(ratelimit.WithClock(f.clock.Now))
	f.rules.Store(rules)

	opts = append([]rlmw.Option{
		rlmw.WithLogger(slog.New(slog.NewTextHandler(f.logs, nil))),
		rlmw.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))),
	}, opts...)

	f.handler = newHandler(t, f.limiter, f.rules.Load, &f.served, opts...)

	return f
}

func newHandler(
	t *testing.T,
	limiter ratelimit.Limiter,
	rules func() *rlmw.Rules,
	served *atomic.Int64,
	opts ...rlmw.Option,
) http.Handler {
	t.Helper()

	limit, err := rlmw.New(limiter, rules, opts...)
	require.NoError(t, err)

	return limit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		served.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
}

func do(t *testing.T, h http.Handler, remote, path string) *httptest.ResponseRecorder {
	t.Helper()

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil)
	r.RemoteAddr = remote

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)

	return rec
}

func perMinute(rate int) *rlmw.Rule {
	return &rlmw.Rule{Limit: ratelimit.PerMinute(rate), Shadow: false, FailClosed: false}
}

func TestNilAndDisabledRulesPassEverything(t *testing.T) {
	t.Parallel()

	f := newFixture(t, nil)

	for range 5 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code)
	}

	f.rules.Store(&rlmw.Rules{Enabled: false, Default: perMinute(1)})

	for range 5 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code)
	}

	assert.Equal(t, int64(10), f.served.Load())
}

func TestDefaultLimitRejectsWith429(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(2)})

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/a").Code)
	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/b").Code)

	rec := do(t, f.handler, client, "/c")
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Equal(t, "30", rec.Header().Get("Retry-After"), "one interval of 2 per minute")
	assert.Empty(t, rec.Header().Get("Ratelimit"), "no headers unless asked")

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, "198.51.100.1:1", "/").Code, "another client")
	assert.Equal(t, int64(3), f.served.Load())
}

func TestRouteBeforeDefault(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{
		Enabled: true,
		Default: perMinute(2),
		Routes: []rlmw.Route{
			{Path: "/svc.v1.Billing/Create", Rule: *perMinute(1)},
			{Path: "/svc.v1.Billing/", Rule: *perMinute(10)},
			{Path: "/", Rule: *perMinute(10)},
		},
	})

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/svc.v1.Billing/Create").Code)
	assert.Equal(t, http.StatusTooManyRequests, do(t, f.handler, client, "/svc.v1.Billing/Create").Code,
		"the exact route")

	res, err := f.limiter.Peek(t.Context(), rlmw.DefaultRule, "203.0.113.7", ratelimit.PerMinute(2))
	require.NoError(t, err)
	assert.True(t, res.Allowed, "the request the route rejected did not count against Default")
	assert.Zero(t, res.Remaining, "one of two used, one left for this Peek")

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/svc.v1.Billing/List").Code, "the longest prefix")
	assert.Equal(t, http.StatusTooManyRequests, do(t, f.handler, client, "/svc.v1.Billing/List").Code,
		"Default rejects")

	res, err = f.limiter.Peek(t.Context(), "/svc.v1.Billing/", "203.0.113.7", ratelimit.PerMinute(10))
	require.NoError(t, err)
	assert.Equal(t, 7, res.Remaining, "the prefix route counted both, the rejected one included")

	res, err = f.limiter.Peek(t.Context(), "/", "203.0.113.7", ratelimit.PerMinute(10))
	require.NoError(t, err)
	assert.Equal(t, 9, res.Remaining, "only the most specific route counts")
}

func TestExemptEmptySubjectAndWithSubject(t *testing.T) {
	t.Parallel()

	rules := &rlmw.Rules{
		Enabled: true,
		Default: perMinute(1),
		Exempt:  []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")},
	}

	f := newFixture(t, rules)

	for range 3 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code, "exempt network")
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, "pipe", "/").Code, "no address: no subject")
	}

	byUser := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(1)},
		rlmw.WithSubject(func(r *http.Request, client string) string {
			if user := r.Header.Get("X-User"); user != "" {
				return "user:" + user
			}

			return client
		}))

	req := func(remote, user string) int {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		r.RemoteAddr = remote
		r.Header.Set("X-User", user)

		rec := httptest.NewRecorder()
		byUser.handler.ServeHTTP(rec, r)

		return rec.Code
	}

	assert.Equal(t, http.StatusNoContent, req("198.51.100.1:1", "alice"))
	assert.Equal(t, http.StatusNoContent, req("198.51.100.1:1", "bob"), "two users behind one address")
	assert.Equal(t, http.StatusTooManyRequests, req("198.51.100.2:1", "alice"), "one user from two addresses")
	assert.Equal(t, http.StatusNoContent, req("198.51.100.1:1", ""), "the address as fallback")
}

func TestIPv6ClientsAreCountedByTheirPrefix(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(1)})

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, "[2001:db8:1:2::1]:1", "/").Code)
	assert.Equal(t, http.StatusTooManyRequests, do(t, f.handler, "[2001:db8:1:2::ffff]:1", "/").Code,
		"another address of the same /64")
	assert.Equal(t, http.StatusNoContent, do(t, f.handler, "[2001:db8:1:3::1]:1", "/").Code, "another /64")
}

func TestShadow(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{
		Enabled: true,
		Shadow:  false,
		Default: perMinute(100),
		Routes:  []rlmw.Route{{Path: "/new", Rule: rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: true}}},
	})

	for range 3 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/new").Code, "the route is a shadow")
	}

	assert.Equal(t, int64(2), shadowed(t, f)["/new"])

	f.rules.Store(&rlmw.Rules{Enabled: true, Shadow: true, Default: perMinute(1)})

	for range 3 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, "198.51.100.1:1", "/").Code, "every rule is a shadow")
	}

	assert.Contains(t, f.logs.String(), "shadow rule let the request through")
	assert.Contains(t, f.logs.String(), "component=ratelimit")
}

// shadowed returns the ratelimit.shadowed sums by rule.
func shadowed(t *testing.T, f *fixture) map[string]int64 {
	t.Helper()

	return counterSums(t, f.reader, "ratelimit.shadowed", "ratelimit.rule")
}

// counterSums returns the sums of the int64 counter name by the values of
// keys, joined with "|".
func counterSums(t *testing.T, reader *sdkmetric.ManualReader, name string, keys ...string) map[string]int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	sums := map[string]int64{}

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}

			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints { //nolint:forcetypeassert // a counter
				values := make([]string, 0, len(keys))

				for _, key := range keys {
					value, _ := point.Attributes.Value(attribute.Key(key))
					values = append(values, value.AsString())
				}

				sums[strings.Join(values, "|")] += point.Value
			}
		}
	}

	return sums
}

func TestRejectedCounter(t *testing.T) {
	t.Parallel()

	outage := failing{err: errors.Join(ratelimit.ErrUnavailable, errors.New("connection refused"))}
	failClosed := rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: false, FailClosed: true}
	shadow := rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: true, FailClosed: true}

	tests := []struct {
		name      string
		limiter   ratelimit.Limiter // nil: a memory limiter
		rule      rlmw.Rule
		onLimited bool
		wantCode  int // of the second request
		want      map[string]int64
	}{
		{
			name: "limited", rule: *perMinute(1), wantCode: http.StatusTooManyRequests,
			want: map[string]int64{"default|limited": 1},
		},
		{
			name: "limited with WithOnLimited", rule: *perMinute(1), onLimited: true, wantCode: http.StatusTeapot,
			want: map[string]int64{"default|limited": 1},
		},
		{
			name: "fail closed", limiter: outage, rule: failClosed, wantCode: http.StatusServiceUnavailable,
			want: map[string]int64{"default|unavailable": 2},
		},
		{
			name: "fail closed with WithOnLimited", limiter: outage, rule: failClosed, onLimited: true,
			wantCode: http.StatusTeapot, want: map[string]int64{"default|unavailable": 2},
		},
		{name: "shadow over its limit", rule: shadow, wantCode: http.StatusNoContent, want: map[string]int64{}},
		{
			name:     "shadow on a store error",
			limiter:  outage,
			rule:     shadow,
			wantCode: http.StatusNoContent,
			want:     map[string]int64{},
		},
		{
			name:     "fail open",
			limiter:  outage,
			rule:     *perMinute(1),
			wantCode: http.StatusNoContent,
			want:     map[string]int64{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				served   atomic.Int64
				onCalls  int
				reader   = sdkmetric.NewManualReader()
				limiter  = tt.limiter
				rules    = &rlmw.Rules{Enabled: true, Default: &tt.rule}
				rejected = func() map[string]int64 {
					return counterSums(t, reader, "ratelimit.rejected", "ratelimit.rule", "ratelimit.reason")
				}
			)

			if limiter == nil {
				limiter = ratelimit.NewMemory(ratelimit.WithClock(limitertest.NewClock().Now))
			}

			opts := []rlmw.Option{
				rlmw.WithLogger(slog.New(slog.DiscardHandler)),
				rlmw.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))),
			}

			if tt.onLimited {
				opts = append(opts, rlmw.WithOnLimited(func(w http.ResponseWriter, _ *http.Request, _ rlmw.Decision) {
					onCalls++
					assert.Equal(t, int64(onCalls), sumOf(rejected()), "counted before onLimited")

					w.WriteHeader(http.StatusTeapot)
				}))
			}

			h := newHandler(t, limiter, func() *rlmw.Rules { return rules }, &served, opts...)

			do(t, h, client, "/")
			assert.Equal(t, tt.wantCode, do(t, h, client, "/").Code)
			assert.Equal(t, tt.want, rejected())
		})
	}
}

func sumOf(sums map[string]int64) int64 {
	var total int64

	for _, v := range sums {
		total += v
	}

	return total
}

// failing is a limiter whose every call fails with err.
type failing struct{ err error }

func (f failing) Allow(context.Context, string, string, ratelimit.Limit) (ratelimit.Result, error) {
	return ratelimit.Result{}, f.err
}

func (f failing) AllowN(context.Context, string, string, ratelimit.Limit, int) (ratelimit.Result, error) {
	return ratelimit.Result{}, f.err
}

func (f failing) Peek(context.Context, string, string, ratelimit.Limit) (ratelimit.Result, error) {
	return ratelimit.Result{}, f.err
}

func (f failing) Reset(context.Context, string, string) error { return f.err }

func TestStoreFailures(t *testing.T) {
	t.Parallel()

	outage := failing{err: errors.Join(ratelimit.ErrUnavailable, errors.New("connection refused"))}

	tests := []struct {
		name    string
		limiter ratelimit.Limiter
		rule    rlmw.Rule
		want    int
		log     string
	}{
		{name: "fail open", limiter: outage, rule: *perMinute(1), want: http.StatusNoContent, log: "store unavailable"},
		{
			name: "fail closed", limiter: outage, want: http.StatusServiceUnavailable, log: "fail_closed=true",
			rule: rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: false, FailClosed: true},
		},
		{
			name: "a shadow never rejects", limiter: outage, want: http.StatusNoContent, log: "fail_closed=false",
			rule: rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: true, FailClosed: true},
		},
		{
			name: "invalid limit passes", want: http.StatusNoContent, log: "invalid limit",
			limiter: failing{err: ratelimit.ErrInvalidLimit},
			rule:    rlmw.Rule{Limit: ratelimit.PerMinute(1), Shadow: false, FailClosed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				served atomic.Int64
				logs   bytes.Buffer
			)

			rules := &rlmw.Rules{Enabled: true, Default: &tt.rule}
			h := newHandler(t, tt.limiter, func() *rlmw.Rules { return rules }, &served,
				rlmw.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))

			assert.Equal(t, tt.want, do(t, h, client, "/").Code)
			assert.Contains(t, logs.String(), tt.log)
		})
	}
}

func TestClientThatWentAwayPassesWithoutALog(t *testing.T) {
	t.Parallel()

	var (
		served atomic.Int64
		logs   bytes.Buffer
	)

	rules := &rlmw.Rules{Enabled: true, Default: perMinute(1)}
	h := newHandler(t, failing{err: context.Canceled}, func() *rlmw.Rules { return rules }, &served,
		rlmw.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	r.RemoteAddr = client

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)

	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Empty(t, logs.String())
}

func TestLiveRules(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(1)})

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code)
	assert.Equal(t, http.StatusTooManyRequests, do(t, f.handler, client, "/").Code)

	// A burst that covers the minute the old limit holds the client.
	raised := &rlmw.Rule{Limit: ratelimit.Limit{Rate: 1000, Period: time.Minute, Burst: 2000}}
	f.rules.Store(&rlmw.Rules{Enabled: true, Default: raised})
	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code, "the raised limit applies")

	f.rules.Store(&rlmw.Rules{Enabled: true, Default: &rlmw.Rule{}}) // invalid

	for range 3 {
		assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code, "the last valid rules stay")
	}

	assert.Equal(t, 1, bytes.Count(f.logs.Bytes(), []byte("rules ignored")), "validated once per pointer")

	f.rules.Store(nil)
	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code, "nil passes everything")
}

func TestOnLimitedAndName(t *testing.T) {
	t.Parallel()

	var got rlmw.Decision

	f := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(1)},
		rlmw.WithName("admin"),
		rlmw.WithOnLimited(func(w http.ResponseWriter, _ *http.Request, d rlmw.Decision) {
			got = d

			w.WriteHeader(http.StatusTeapot)
		}))

	do(t, f.handler, client, "/")

	assert.Equal(t, http.StatusTeapot, do(t, f.handler, client, "/").Code)
	assert.Equal(t, "admin:default", got.Rule)
	assert.False(t, got.Result.Allowed)
	assert.Equal(t, time.Minute, got.Result.RetryAfter)
	assert.NoError(t, got.Err)
}

func TestRateLimitHeaders(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{
		Enabled: true,
		Default: &rlmw.Rule{Limit: ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100}},
		Routes:  []rlmw.Route{{Path: "/create", Rule: *perMinute(2)}},
	}, rlmw.WithRateLimitHeaders(true))

	rec := do(t, f.handler, client, "/create")
	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Equal(t, `"/create";q=2;w=60, "default";q=600;w=60`, rec.Header().Get("Ratelimit-Policy"))
	assert.Equal(t, `"/create";r=1;t=30, "default";r=99;t=1`, rec.Header().Get("Ratelimit"))

	do(t, f.handler, client, "/create")

	rec = do(t, f.handler, client, "/create")
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Equal(t, `"/create";q=2;w=60`, rec.Header().Get("Ratelimit-Policy"), "Default did not count it")
	assert.Equal(t, `"/create";r=0;t=60`, rec.Header().Get("Ratelimit"))
	assert.Equal(t, "30", rec.Header().Get("Retry-After"))

	routeOnly := newFixture(t, &rlmw.Rules{
		Enabled: true,
		Routes:  []rlmw.Route{{Path: "/create", Rule: *perMinute(2)}},
	}, rlmw.WithRateLimitHeaders(true))

	rec = do(t, routeOnly.handler, client, "/other")
	assert.Equal(t, http.StatusNoContent, rec.Code, "no rule counts it")
	assert.Empty(t, rec.Header().Get("Ratelimit"), "nothing counted, nothing to tell")
}

func TestSwappedRulesSettleOnTheLatest(t *testing.T) {
	t.Parallel()

	f := newFixture(t, &rlmw.Rules{Enabled: true, Default: perMinute(1000)})

	var wg sync.WaitGroup

	for i := range 50 {
		wg.Go(func() {
			f.rules.Store(&rlmw.Rules{Enabled: true, Default: perMinute(1000 + i)})
			do(t, f.handler, "198.51.100.1:1", "/")
		})
	}

	wg.Wait()

	// The latest pointer is a strict limit: whatever the interleaving above,
	// the middleware must not keep an older one.
	f.rules.Store(&rlmw.Rules{Enabled: true, Default: perMinute(1)})

	assert.Equal(t, http.StatusNoContent, do(t, f.handler, client, "/").Code)
	assert.Equal(t, http.StatusTooManyRequests, do(t, f.handler, client, "/").Code)
}
