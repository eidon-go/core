package middleware_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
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
			Rule: rlmw.Rule{Limit: ratelimit.PerMinute(2), Shadow: false, FailClosed: false},
		}},
		Exempt: nil,
	})

	limit, err := rlmw.New(limiter, rules.Load)
	if err != nil {
		fmt.Println(err)

		return
	}

	handler := limit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	for range 3 {
		r := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
			"/billing.v1.InvoiceService/Create", nil)
		r.RemoteAddr = "203.0.113.7:4000"

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)

		fmt.Println(rec.Code, "Retry-After:", rec.Header().Get("Retry-After") != "")
	}
	// Output:
	// 200 Retry-After: false
	// 200 Retry-After: false
	// 429 Retry-After: true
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
