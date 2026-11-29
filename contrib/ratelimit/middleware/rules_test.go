package middleware_test

import (
	"net/http"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/contrib/ratelimit"
	rlmw "github.com/eidon-go/core/contrib/ratelimit/middleware"
)

func TestRulesValidate(t *testing.T) {
	t.Parallel()

	valid := rlmw.Rule{Limit: ratelimit.PerMinute(30), Shadow: false, FailClosed: false}

	tests := []struct {
		name  string
		rules *rlmw.Rules
		want  []string
	}{
		{name: "nil", rules: nil},
		{
			name: "complete",
			rules: &rlmw.Rules{
				Enabled: true,
				Default: &rlmw.Rule{Limit: ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100}},
				Routes: []rlmw.Route{
					{Path: "/billing.v1.InvoiceService/Create", Rule: valid},
					{Path: "/billing.v1.InvoiceService/", Rule: valid},
				},
				Exempt: []netip.Prefix{netip.MustParsePrefix("203.0.113.10/32")},
			},
		},
		{
			name:  "disabled rules are validated too",
			rules: &rlmw.Rules{Enabled: false, Default: &rlmw.Rule{}},
			want:  []string{"default", "rate 0"},
		},
		{
			name: "every route problem at once",
			rules: &rlmw.Rules{Routes: []rlmw.Route{
				{Path: "billing.v1.InvoiceService/Create", Rule: valid},
				{Path: "/a", Rule: valid},
				{Path: "/a", Rule: valid},
				{Path: "/b", Rule: rlmw.Rule{}},
			}},
			want: []string{"must start with '/'", `duplicate path "/a"`, "routes[3] /b"},
		},
		{
			name:  "invalid exempt prefix",
			rules: &rlmw.Rules{Exempt: []netip.Prefix{{}}},
			want:  []string{"exempt[0]"},
		},
		{
			name:  "non-canonical exempt prefix",
			rules: &rlmw.Rules{Exempt: []netip.Prefix{netip.MustParsePrefix("10.0.0.5/8")}},
			want:  []string{"exempt[0]", "want 10.0.0.0/8"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.rules.Validate()
			if len(tt.want) == 0 {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, rlmw.ErrInvalidRules)

			for _, want := range tt.want {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestNewChecksItsArguments(t *testing.T) {
	t.Parallel()

	rules := func() *rlmw.Rules { return &rlmw.Rules{Default: &rlmw.Rule{}} }

	_, err := rlmw.New(nil, rules)
	require.ErrorIs(t, err, rlmw.ErrInvalidConfig)

	_, err = rlmw.New(ratelimit.NewMemory(), nil)
	require.ErrorIs(t, err, rlmw.ErrInvalidConfig)

	_, err = rlmw.New(ratelimit.NewMemory(), rules)
	require.ErrorIs(t, err, rlmw.ErrInvalidRules, "the rules are validated once in New")

	limit, err := rlmw.New(ratelimit.NewMemory(), func() *rlmw.Rules { return nil })
	require.NoError(t, err)
	assert.NotNil(t, limit(http.NotFoundHandler()))
}

func TestNewChecksItsOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opt  rlmw.Option
		ok   bool
	}{
		{name: "whole IPv6 address", opt: rlmw.WithIPv6Prefix(128), ok: true},
		{name: "IPv6 prefix zero", opt: rlmw.WithIPv6Prefix(0)},
		{name: "IPv6 prefix too long", opt: rlmw.WithIPv6Prefix(129)},
		{
			name: "canonical proxies",
			opt:  rlmw.WithTrustedProxies(netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")),
			ok:   true,
		},
		{name: "invalid proxy", opt: rlmw.WithTrustedProxies(netip.Prefix{})},
		{name: "proxy with host bits", opt: rlmw.WithTrustedProxies(netip.MustParsePrefix("10.0.0.5/8"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := rlmw.New(ratelimit.NewMemory(), func() *rlmw.Rules { return nil }, tt.opt)
			if tt.ok {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, rlmw.ErrInvalidConfig)
		})
	}
}
