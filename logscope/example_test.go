package logscope_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/eidon-go/core/logscope"
)

// The access log is the outer layer, authentication the inner one: the
// access log line, written after the call, carries the user the
// authentication found.
func Example() {
	// Once, in main: every *Context record gets the attributes of its scope.
	slog.SetDefault(slog.New(logscope.Handler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		AddSource: false,
		Level:     slog.LevelInfo,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.Attr{} // stable example output
			}

			return a
		},
	}))))

	accessLog := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := logscope.New(r.Context())
			next.ServeHTTP(w, r.WithContext(ctx))
			slog.InfoContext(ctx, "request done", slog.String("path", r.URL.Path))
		})
	}

	auth := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			logscope.Add(r.Context(), slog.String("user.id", "u-42")) // from the token
			next.ServeHTTP(w, r)
		})
	}

	handler := accessLog(auth(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		slog.InfoContext(r.Context(), "listing boards")
	})))

	handler.ServeHTTP(
		httptest.NewRecorder(),
		httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/boards", nil),
	)

	// Output:
	// level=INFO msg="listing boards" user.id=u-42
	// level=INFO msg="request done" path=/boards user.id=u-42
}

// Attrs serves output that is not written through slog.
func ExampleAttrs() {
	ctx := logscope.New(context.Background())
	logscope.Add(ctx, slog.String("user.id", "u-42"), slog.String("tenant", "acme"))

	for _, attr := range logscope.Attrs(ctx) {
		os.Stdout.WriteString(attr.String() + "\n")
	}

	// Output:
	// user.id=u-42
	// tenant=acme
}
