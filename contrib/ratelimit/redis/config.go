package redis

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultTimeout is the default of Config.Timeout.
const DefaultTimeout = 100 * time.Millisecond

// Config configures a Redis limiter. It is static: the limits themselves are
// arguments of every call.
type Config struct {
	// Prefix starts every key, <Prefix>:{<sha256(subject)>}:<rule>. Required,
	// and unique per service and environment ("prod:billing"): two services
	// on one Redis with the same prefix count one client address together.
	// No ':' at the end (it is added), no '{' or '}' (the cluster hash tag).
	Prefix string `json:"prefix" yaml:"prefix"`

	// Timeout bounds one call to the store: a Redis that hangs must not hold
	// every request for the client's read timeout. Default DefaultTimeout;
	// < 0: none (the ctx deadline only). It is a context deadline, which
	// go-redis honors only with ContextTimeoutEnabled on the client (the redis
	// module's Client turns it on); without it the client's ReadTimeout and
	// WriteTimeout bound the call.
	//
	// Timeout includes getting a connection from the pool, and dialing one
	// when the pool has none to give (it finds an expired one, or no idle
	// one): DNS, TCP, HELLO/AUTH. The redis module's Client runs the pool
	// reaper with a lifetime jitter by default, so expired connections are
	// usually replaced in the background; a call may still find one first.
	// For a tight Timeout keep a warm floor (on the redis module's Config:
	// MinIdleConns, a capacity decision, together with the jitter), or, for a
	// single node behind a stable address (a Kubernetes Service), turn
	// recycling off (ConnMaxLifetime: -1, ConnMaxIdleTime: -1).
	Timeout time.Duration `json:"timeout" yaml:"timeout"`
}

// Validate reports every problem of c at once; each wraps ErrInvalidConfig.
func (c Config) Validate() error {
	var errs []error

	if c.Prefix == "" {
		errs = append(errs, fmt.Errorf("%w: prefix is required", ErrInvalidConfig))
	}

	if strings.HasSuffix(c.Prefix, ":") {
		errs = append(errs, fmt.Errorf("%w: prefix %q must not end with ':'", ErrInvalidConfig, c.Prefix))
	}

	if strings.ContainsAny(c.Prefix, "{}") {
		errs = append(errs, fmt.Errorf("%w: prefix %q must not contain '{' or '}' (the cluster hash tag)",
			ErrInvalidConfig, c.Prefix))
	}

	return errors.Join(errs...)
}

func (c Config) withDefaults() Config {
	if c.Timeout == 0 {
		c.Timeout = DefaultTimeout
	}

	return c
}
