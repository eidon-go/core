package ratelimit_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/eidon-go/core/contrib/ratelimit"
)

// A handler limits the failed sign-ins of an account itself: the subject is in
// the request body, which the middleware does not read, and only failures
// count. Peek checks without counting; a failure is counted with Allow, a
// success forgets the failures with Reset. An empty email is rejected before
// anything is counted: normalize and check the subject first.
func ExampleLimiter() {
	limiter := ratelimit.NewMemory() // a redis.Limiter in a service with replicas
	limit := ratelimit.PerHour(5)

	signIn := func(ctx context.Context, email string, passwordOK bool) error {
		res, err := limiter.Peek(ctx, "login-failures", email, limit)

		switch {
		case errors.Is(err, ratelimit.ErrUnavailable):
			// Fail open: an outage of the limiter must not stop sign-ins.
		case err != nil:
			return err
		case !res.Allowed:
			return fmt.Errorf("too many failed attempts, retry in %s", res.RetryAfter)
		}

		if !passwordOK {
			_, _ = limiter.Allow(ctx, "login-failures", email, limit)

			return errors.New("wrong password")
		}

		// Fail open here too: a failed Reset only leaves the old failures counted.
		_ = limiter.Reset(ctx, "login-failures", email)

		return nil
	}

	err := signIn(context.Background(), "", false)
	fmt.Println(errors.Is(err, ratelimit.ErrInvalidKey))
	// Output: true
}
