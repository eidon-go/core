package middleware

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"

	"github.com/eidon-go/core/contrib/ratelimit"
	"github.com/eidon-go/core/contrib/ratelimit/internal/telemetry"
)

// DefaultRule is the rule name of Rules.Default in the limiter's keys and
// metrics and in Decision.Rule, after the WithName prefix.
const DefaultRule = "default"

// Rules are the limits of one server. They are live: the middleware reads
// them through its source on every request, so a service can replace them at
// runtime. Treat a published *Rules as immutable and swap the pointer (e.g.
// with atomic.Pointer) instead of changing it.
type Rules struct {
	// Enabled switches the middleware on. Off, every request passes and
	// nothing is counted.
	Enabled bool `json:"enabled" yaml:"enabled"`

	// Shadow counts every request and reports what would have been limited
	// (logs, the ratelimit.shadowed metric) without limiting anything: the way
	// to roll out new limits. Rule.Shadow does the same for one rule.
	Shadow bool `json:"shadow" yaml:"shadow"`

	// Default limits every request of a subject to the server. nil: none.
	Default *Rule `json:"default" yaml:"default"`

	// Routes limit requests by path (r.URL.Path, case-sensitive), on top of
	// Default and before it. A request is counted against the most specific
	// matching route only (an exact path before the longest prefix).
	Routes []Route `json:"routes" yaml:"routes"`

	// Exempt lists the client networks that are never limited (an office, a
	// load-test runner), matched by ClientIP whatever WithSubject returns.
	// Canonical prefixes only: "10.0.0.0/8", not "10.0.0.5/8".
	Exempt []netip.Prefix `json:"exempt" yaml:"exempt"`
}

// Rule is a limit with its failure and rollout policy.
type Rule struct {
	ratelimit.Limit `yaml:",inline"`

	// Shadow reports instead of limiting, for this rule only.
	Shadow bool `json:"shadow" yaml:"shadow"`

	// FailClosed rejects requests while the store is unavailable (503 by
	// default), for limits that protect something costly (sending emails).
	// Default: fail open, the request passes and the error is logged. A
	// shadow rule never rejects, FailClosed or not.
	FailClosed bool `json:"failClosed" yaml:"failClosed"`
}

// Route is a rule for the requests of one path. With Connect and gRPC the path
// is the procedure: "/pkg.v1.Service/Method"; a Path ending in "/" is a prefix
// ("/pkg.v1.Service/": every method of the service).
type Route struct {
	Rule `yaml:",inline"`

	Path string `json:"path" yaml:"path"`
}

// Validate reports every problem of r at once; each wraps ErrInvalidRules. A
// disabled r is validated too: switching it on must not need another check.
func (r *Rules) Validate() error {
	if r == nil {
		return nil
	}

	var errs []error

	if r.Default != nil {
		if err := r.Default.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%w: default: %w", ErrInvalidRules, err))
		}
	}

	seen := make(map[string]struct{}, len(r.Routes))

	for idx, route := range r.Routes {
		if !strings.HasPrefix(route.Path, "/") {
			errs = append(errs, fmt.Errorf("%w: routes[%d]: path %q must start with '/'",
				ErrInvalidRules, idx, route.Path))
		}

		if _, dup := seen[route.Path]; dup {
			errs = append(errs, fmt.Errorf("%w: routes[%d]: duplicate path %q", ErrInvalidRules, idx, route.Path))
		}

		seen[route.Path] = struct{}{}

		if err := route.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%w: routes[%d] %s: %w", ErrInvalidRules, idx, route.Path, err))
		}
	}

	for idx, prefix := range r.Exempt {
		if err := checkPrefix(ErrInvalidRules, "exempt", idx, prefix); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// compiled are valid Rules prepared for matching, rule names prefixed.
type compiled struct {
	enabled  bool
	shadow   bool
	exemptOf []netip.Prefix
	def      *compiledRule
	exact    map[string]*compiledRule
	prefixes []*compiledRule // paths ending in "/", longest first
}

type compiledRule struct {
	Rule

	path string // "" for Default
	name string // the limiter's rule name
}

// compile prepares valid rules; nil for nil rules.
func compile(rules *Rules, name string) *compiled {
	if rules == nil {
		return nil
	}

	prefixed := func(rule string) string {
		if name == "" {
			return rule
		}

		return name + ":" + rule
	}

	c := &compiled{
		enabled:  rules.Enabled,
		shadow:   rules.Shadow,
		exemptOf: slices.Clone(rules.Exempt),
		def:      nil,
		exact:    make(map[string]*compiledRule, len(rules.Routes)),
		prefixes: nil,
	}

	if rules.Default != nil {
		c.def = &compiledRule{Rule: *rules.Default, path: "", name: prefixed(DefaultRule)}
	}

	for _, route := range rules.Routes {
		rule := &compiledRule{Rule: route.Rule, path: route.Path, name: prefixed(route.Path)}
		c.exact[route.Path] = rule

		if strings.HasSuffix(route.Path, "/") {
			c.prefixes = append(c.prefixes, rule)
		}
	}

	slices.SortFunc(c.prefixes, func(a, b *compiledRule) int { return len(b.path) - len(a.path) })

	return c
}

// match returns the rules that count a request to path: the most specific
// route, then Default.
func (c *compiled) match(path string) []*compiledRule {
	matched := make([]*compiledRule, 0, 2) //nolint:mnd // a route and the default

	if rule, ok := c.exact[path]; ok {
		matched = append(matched, rule)
	} else {
		for _, rule := range c.prefixes {
			if strings.HasPrefix(path, rule.path) {
				matched = append(matched, rule)

				break
			}
		}
	}

	if c.def != nil {
		matched = append(matched, c.def)
	}

	return matched
}

func (c *compiled) exempt(addr netip.Addr) bool {
	return trusted(addr, c.exemptOf)
}

func ruleAttr(rule string) attribute.KeyValue {
	return telemetry.RuleKey.String(rule)
}
