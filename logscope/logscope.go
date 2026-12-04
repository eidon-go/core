// Package logscope carries request-scoped log attributes that inner layers of a
// request add and every layer logs, the outer ones included.
//
// A request passes a chain of middleware. The outer layers log it (access log,
// panic recovery, "request failed"); the inner ones learn what every line of
// the request should carry (authentication learns the user, a resolver the
// tenant). A value added with context.WithValue flows only inward, so the
// outer layers never see it. A scope is a mutable set of attributes in the
// context: the outermost layer opens it, any layer adds to it, and Handler
// appends it to every record logged with a *Context method.
//
//	ctx = logscope.New(ctx)                         // outermost layer (the server)
//	logscope.Add(ctx, slog.String("user.id", id))   // any inner layer
//	slog.SetDefault(slog.New(logscope.Handler(h)))  // once, in main
//
// The attributes are plain slog attributes: with the OpenTelemetry slog bridge
// they become log record attributes, with a JSON handler fields of the line.
// Keep them per request (ids, route); per-process values belong in the
// logger or the OpenTelemetry resource.
package logscope

import (
	"context"
	"log/slog"
	"slices"
	"sync"
)

type ctxKey struct{}

// scope is the attribute set of one request. The context holds a pointer to
// it, so an inner layer adds to what an outer layer logs after the call.
type scope struct {
	mu    sync.Mutex
	attrs []slog.Attr
}

// New returns ctx with a new, empty scope. If ctx already carries a scope, it
// returns ctx unchanged: a server and an application interceptor may both call
// New and share the outer scope, so the server's own lines see what the
// application adds.
func New(ctx context.Context) context.Context {
	if _, ok := from(ctx); ok {
		return ctx
	}

	return context.WithValue(ctx, ctxKey{}, &scope{mu: sync.Mutex{}, attrs: nil})
}

// Add adds attrs to the scope of ctx. An attribute replaces an earlier one with
// the same key, so a request carries one value per key. Without a scope (a
// background job, a test) Add does nothing. Safe for concurrent use.
func Add(ctx context.Context, attrs ...slog.Attr) {
	s, ok := from(ctx)
	if !ok || len(attrs) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, attr := range attrs {
		i := slices.IndexFunc(s.attrs, func(a slog.Attr) bool { return a.Key == attr.Key })
		if i >= 0 {
			s.attrs[i] = attr

			continue
		}

		s.attrs = append(s.attrs, attr)
	}
}

// Attrs returns a copy of the attributes of the scope of ctx, in the order
// their keys were first added; nil without a scope. For output that is not
// written through a slog.Handler (an access logger of its own).
func Attrs(ctx context.Context) []slog.Attr {
	s, ok := from(ctx)
	if !ok {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.attrs)
}

func from(ctx context.Context) (*scope, bool) {
	s, ok := ctx.Value(ctxKey{}).(*scope)

	return s, ok
}

// Handler returns a slog.Handler that adds the attributes of the scope of the
// record's context to every record, then passes it to next. Records logged
// without a context (Info rather than InfoContext) or outside a scope pass
// through unchanged. After WithGroup the attributes land in that group, like
// any attribute of the record.
func Handler(next slog.Handler) slog.Handler {
	return handler{next: next}
}

type handler struct {
	next slog.Handler
}

func (h handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h handler) Handle(ctx context.Context, record slog.Record) error {
	if attrs := Attrs(ctx); len(attrs) > 0 {
		// A copy: the caller (a fan-out handler) may pass the same record on.
		record = record.Clone()
		record.AddAttrs(attrs...)
	}

	return h.next.Handle(ctx, record) //nolint:wrapcheck // a pass-through handler
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return handler{next: h.next.WithAttrs(attrs)}
}

func (h handler) WithGroup(name string) slog.Handler {
	return handler{next: h.next.WithGroup(name)}
}
