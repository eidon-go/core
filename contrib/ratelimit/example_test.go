package ratelimit_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/eidon-go/core/contrib/ratelimit"
)

var (
	errWrongPassword = errors.New("wrong password")
	errTooMany       = errors.New("too many failed attempts")
)

// A handler limits the failed sign-ins of an account itself: the subject is in
// the request body, which the middleware does not read, and only failures
// count. Peek checks without counting; a failure is counted with Allow, a
// success forgets the failures with Reset.
func ExampleLimiter() {
	limiter := ratelimit.NewMemory() // a redis.Limiter in a service with replicas
	limit := ratelimit.PerHour(3)

	signIn := func(ctx context.Context, email string, passwordOK bool) error {
		res, err := limiter.Peek(ctx, "login-failures", email, limit)

		switch {
		case errors.Is(err, ratelimit.ErrUnavailable):
			// Fail open: an outage of the limiter must not stop sign-ins.
		case err != nil:
			return err
		case !res.Allowed:
			return errTooMany // and res.RetryAfter for the Retry-After header
		}

		if !passwordOK {
			_, _ = limiter.Allow(ctx, "login-failures", email, limit)

			return errWrongPassword
		}

		// Fail open here too: a failed Reset only leaves the old failures counted.
		_ = limiter.Reset(ctx, "login-failures", email)

		return nil
	}

	ctx := context.Background()

	fmt.Println(signIn(ctx, "a@example.com", false))
	fmt.Println(signIn(ctx, "a@example.com", true))

	for range 4 {
		fmt.Println(signIn(ctx, "a@example.com", false))
	}

	fmt.Println(signIn(ctx, "a@example.com", true), "- even with the right password")
	// Output:
	// wrong password
	// <nil>
	// wrong password
	// wrong password
	// wrong password
	// too many failed attempts
	// too many failed attempts - even with the right password
}

// A weighted call takes several requests at once, all or none: an export of
// 40 rows from a quota of 100 rows a minute. A rejected call takes nothing and
// tells what a smaller one may still take.
func ExampleLimiter_allowN() {
	limiter := ratelimit.NewMemory()
	limit := ratelimit.Limit{Rate: 100, Period: time.Minute, Burst: 100}
	ctx := context.Background()

	for range 3 {
		res, err := limiter.AllowN(ctx, "export-rows", "account-42", limit, 40)
		if err != nil {
			fmt.Println(err)

			return
		}

		fmt.Println(res.Allowed, res.Remaining)
	}
	// Output:
	// true 60
	// true 20
	// false 20
}
