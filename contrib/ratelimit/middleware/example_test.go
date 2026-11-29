package middleware_test

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/eidon-go/core/contrib/ratelimit"
	rlmw "github.com/eidon-go/core/contrib/ratelimit/middleware"
)

// The middleware limits every request of a client to the server, and one
// procedure more strictly. The rules are live: swap the pointer to change them.
func ExampleNew() {
	limiter := ratelimit.NewMemory() // a redis.Limiter in a service with replicas

	var rules atomic.Pointer[rlmw.Rules]

	rules.Store(&rlmw.Rules{
		Enabled: true,
		Shadow:  false,
		Default: &rlmw.Rule{
			Limit:      ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100},
			Shadow:     false,
			FailClosed: false,
		},
		Routes: []rlmw.Route{{
			Path: "/billing.v1.InvoiceService/Create",
			Rule: rlmw.Rule{Limit: ratelimit.PerMinute(30), Shadow: false, FailClosed: false},
		}},
		Exempt: nil,
	})

	limit, err := rlmw.New(limiter, rules.Load, rlmw.WithName("public"))
	if err != nil {
		fmt.Println(err)

		return
	}

	handler := limit(http.NotFoundHandler())
	_ = handler

	fmt.Println("ready")
	// Output: ready
}

// Authenticated requests are counted per user, anonymous ones per client
// address; a request without either is not limited.
func ExampleWithSubject() {
	type userKey struct{}

	subject := rlmw.WithSubject(func(r *http.Request, client string) string {
		if user, ok := r.Context().Value(userKey{}).(string); ok {
			return "user:" + user
		}

		if client == "" {
			return "" // no address: not limited, rather than one shared counter
		}

		return "ip:" + client
	})

	_, err := rlmw.New(ratelimit.NewMemory(), func() *rlmw.Rules { return nil }, subject)
	fmt.Println(err)
	// Output: <nil>
}
