package otel

import "errors"

// ErrInvalidConfig is wrapped by every error from Config.Validate and by the
// errors New returns for invalid option values.
var ErrInvalidConfig = errors.New("otel: invalid config")
