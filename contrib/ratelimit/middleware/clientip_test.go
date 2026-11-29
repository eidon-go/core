package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"

	rlmw "github.com/eidon-go/core/contrib/ratelimit/middleware"
)

func request(t *testing.T, remote string, forwarded ...string) *http.Request {
	t.Helper()

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r.RemoteAddr = remote

	for _, f := range forwarded {
		r.Header.Add("X-Forwarded-For", f)
	}

	return r
}

func TestClientIP(t *testing.T) {
	t.Parallel()

	proxies := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")}

	tests := []struct {
		name      string
		remote    string
		forwarded []string
		trusted   []netip.Prefix
		want      string // "" for not ok
	}{
		{name: "peer", remote: "203.0.113.7:4000", want: "203.0.113.7"},
		{
			name: "forwarded-for ignored without trusted proxies", remote: "203.0.113.7:4000",
			forwarded: []string{"198.51.100.1"}, want: "203.0.113.7",
		},
		{
			name: "forwarded-for of an untrusted peer ignored", remote: "203.0.113.7:4000",
			forwarded: []string{"198.51.100.1"}, trusted: proxies, want: "203.0.113.7",
		},
		{
			name: "rightmost untrusted entry", remote: "10.0.0.2:4000",
			forwarded: []string{"6.6.6.6, 198.51.100.1, 10.0.0.1"}, trusted: proxies, want: "198.51.100.1",
		},
		{
			name: "several fields are one list", remote: "10.0.0.2:4000",
			forwarded: []string{"6.6.6.6", "198.51.100.1", "10.0.0.1"}, trusted: proxies, want: "198.51.100.1",
		},
		{
			name: "every entry trusted: the leftmost", remote: "10.0.0.2:4000",
			forwarded: []string{"10.0.0.9, 10.0.0.1"}, trusted: proxies, want: "10.0.0.9",
		},
		{name: "trusted peer without the header", remote: "10.0.0.2:4000", trusted: proxies, want: "10.0.0.2"},
		{
			name: "unparsable entry", remote: "10.0.0.2:4000",
			forwarded: []string{"198.51.100.1, garbage"}, trusted: proxies, want: "",
		},
		{
			name: "unparsable leftmost entry", remote: "10.0.0.2:4000",
			forwarded: []string{"garbage, 10.0.0.1"}, trusted: proxies, want: "",
		},
		{
			name: "entries with ports and brackets", remote: "[fd00::1]:4000",
			forwarded: []string{"[2001:db8::1]:5000, 10.0.0.1:80"}, trusted: proxies, want: "2001:db8::1",
		},
		{name: "IPv4-mapped peer", remote: "[::ffff:203.0.113.7]:4000", want: "203.0.113.7"},
		{name: "zone dropped", remote: "[fe80::1%eth0]:4000", want: "fe80::1"},
		{name: "bare address", remote: "203.0.113.7", want: "203.0.113.7"},
		{name: "no address", remote: "pipe", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			addr, ok := rlmw.ClientIP(request(t, tt.remote, tt.forwarded...), tt.trusted...)
			if tt.want == "" {
				assert.False(t, ok)

				return
			}

			assert.True(t, ok)
			assert.Equal(t, tt.want, addr.String())
		})
	}
}

func TestClientSubject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		remote string
		bits   int
		want   string
	}{
		{name: "IPv4", remote: "203.0.113.7:1", bits: 64, want: "203.0.113.7"},
		{name: "IPv6 cut to its /64", remote: "[2001:db8:1:2:3:4:5:6]:1", bits: 64, want: "2001:db8:1:2::/64"},
		{name: "whole IPv6 address", remote: "[2001:db8::6]:1", bits: 128, want: "2001:db8::6"},
		{name: "bits out of range", remote: "[2001:db8::6]:1", bits: 0, want: "2001:db8::6"},
		{name: "IPv4-mapped is IPv4, not a /64", remote: "[::ffff:203.0.113.7]:1", bits: 64, want: "203.0.113.7"},
		{name: "no address", remote: "pipe", bits: 64, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, rlmw.ClientSubject(request(t, tt.remote), tt.bits))
		})
	}
}
