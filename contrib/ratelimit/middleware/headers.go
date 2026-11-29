package middleware

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/eidon-go/core/contrib/ratelimit"
)

// counted is one rule that counted a request, for the RateLimit fields.
type counted struct {
	rule   string
	result ratelimit.Result
}

// setRateLimitHeaders writes RateLimit-Policy and RateLimit of
// draft-ietf-httpapi-ratelimit-headers-11, one item per rule.
func setRateLimitHeaders(h http.Header, items []counted) {
	if len(items) == 0 {
		return
	}

	policies := make([]string, 0, len(items))
	limits := make([]string, 0, len(items))

	for _, item := range items {
		name := sfString(item.rule)
		quota, window := policyOf(item.result.Limit)

		policies = append(policies, name+";q="+strconv.Itoa(quota)+";w="+strconv.Itoa(window))
		limits = append(limits, name+";r="+strconv.Itoa(item.result.Remaining)+
			";t="+strconv.Itoa(ceilSeconds(item.result.ResetAfter)))
	}

	// Canonical forms of RateLimit-Policy and RateLimit: field names are
	// case-insensitive, and Header.Set canonicalizes them anyway.
	h.Set("Ratelimit-Policy", strings.Join(policies, ", "))
	h.Set("Ratelimit", strings.Join(limits, ", "))
}

// policyOf returns q and w: Rate per Period in whole seconds rounded up, or
// per one second (q scaled, rounded down) for a Period under a second.
func policyOf(limit ratelimit.Limit) (int, int) {
	if limit.Period >= time.Second {
		return limit.Rate, ceilSeconds(limit.Period)
	}

	return int(int64(limit.Rate) * int64(time.Second) / int64(limit.Period)), 1
}

// ceilSeconds is d in whole seconds, rounded up.
func ceilSeconds(d time.Duration) int {
	return int(math.Ceil(d.Seconds()))
}

// sfString is s as a Structured Field String: quoted, with '"' and '\'
// escaped and characters outside printable ASCII replaced by '?'.
func sfString(s string) string {
	var builder strings.Builder

	builder.Grow(len(s) + 2) //nolint:mnd // the quotes
	builder.WriteByte('"')

	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			builder.WriteByte('\\')
			builder.WriteRune(r)
		case r < 0x20 || r > 0x7e:
			builder.WriteByte('?')
		default:
			builder.WriteRune(r)
		}
	}

	builder.WriteByte('"')

	return builder.String()
}
