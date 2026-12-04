# logscope

Request-scoped log attributes that inner layers of a request add and every layer logs, the
outer ones included.

```go
// Once, in main: every *Context record gets the attributes of its scope.
slog.SetDefault(slog.New(logscope.Handler(handler)))

// The outermost layer of a request (the server) opens a scope.
ctx = logscope.New(ctx)

// Any inner layer, with ctx or a context derived from it.
logscope.Add(ctx, slog.String("user.id", userID))

// The outer layer's line, written after the call, carries user.id.
slog.InfoContext(ctx, "request done", "status", status)
```

Only loggers built on the wrapped handler add the scope: `slog.SetDefault` does not change a
`*slog.Logger` created before it, so build injected loggers from `logscope.Handler` too.

A value added with `context.WithValue` flows only inward: the access log or the panic-recovery
line of an outer layer never sees what authentication found out. A scope is a mutable attribute
set in the context, opened by the outer layer and filled by the inner ones.

- `New` is idempotent: if `ctx` already carries a scope, `New` returns `ctx` unchanged. A server
  and an application interceptor can both call it and share one scope.
- `Add` without a scope (a background job, a test) does nothing. A later attribute with the same
  key replaces the earlier one. `Add` is safe for concurrent use, for example by a stream's
  goroutines.
- `Handler` wraps any `slog.Handler`. Records logged without a context (`Info` rather than
  `InfoContext`) or outside a scope pass through unchanged. After `WithGroup` the attributes land
  in that group. The record is cloned before it is changed, so a fan-out handler passes the
  original on.
- `Attrs` returns a copy of the scope's attributes, for output that does not go through slog.

Keep scope attributes per request (user, tenant, route). Per-process values (version, pod)
belong in the logger or the OpenTelemetry resource. With the OpenTelemetry slog bridge the
attributes become log record attributes, not resource attributes. A per-user value is still
high-cardinality: keep it out of index labels and metric labels in the pipeline downstream.
