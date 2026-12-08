# app

Runs the components of a service — anything implementing
[`lifecycle.Resource`](../lifecycle/README.md) — through one managed lifecycle.

```go
func main() {
    a := app.New(
        app.WithShutdownTimeout(30*time.Second),
        app.WithShutdownDelay(5*time.Second), // let load balancers notice
        app.WithStartTimeout(time.Minute),
    )

    a.Add(telemetry)               // dependencies first: telemetry is flushed last
    a.Add(cfg)
    a.Add(db, app.WithReadiness()) // cannot serve without it: its health gates readiness
    a.Add(cache)                   // serves without it, degraded: health is diagnostic
    a.Add(grpcServer)
    a.Add(httpServer)

    if err := a.Run(context.Background()); err != nil {
        log.Fatal(err)
    }
}
```

## Lifecycle

1. **Start.** Every `lifecycle.Starter` is started in registration order. If one fails (or the
   start timeout or a signal hits), every component is shut down as in step 3 — the started ones,
   the one that failed and the ones never started, since any of them may hold resources from
   construction on. A failure is returned; a signal is a clean stop. The ctx every `Start` gets is
   cancelled once the start phase is over: background work launched in `Start` needs a context of
   its own.
2. **Run.** Every `lifecycle.Runner` runs concurrently until the context passed to `Run` is
   cancelled, a shutdown signal arrives, or any runner returns. A runner returning `nil` early is
   reported as `ErrRunnerStopped`. Without runners the app runs until the context is cancelled or
   a signal arrives.
3. **Shutdown.** Readiness fails at once; after the optional shutdown delay (skipped when a
   runner failed), under one timeout: the context of every `Run` is cancelled, every runner is
   shut down concurrently (which makes its `Run` return), the app waits for every `Run` to
   return, then the other components are shut down in reverse order. Runners shut down
   concurrently so that one server's drain does not eat into another's budget; they may depend
   on resources, not on each other.

Every `Shutdown` call is bounded: once the timeout has expired a component still gets 100ms to
force-close, and is then abandoned (its goroutine leaks) and reported with `ErrShutdownTimeout`.
Runners whose `Run` has not returned 100ms after that are reported the same way. So `ctx`-less
closes such as a pool's `Close()` cannot hang the process — but the phase can overrun the timeout
by up to 200ms for the runners (force-close grace, then the grace for `Run` to return) plus 100ms
per other component still pending; size the timeout (and the Kubernetes termination grace period)
accordingly.

During the shutdown delay runners keep running with their context intact; only readiness fails.
A runner that returns during the delay ends it.

`Run` returns `nil` after a clean stop; otherwise the cause joined with every shutdown error. It
may be called once (`ErrAlreadyStarted` afterwards).

## Options

| Option | Default | |
|---|---|---|
| `WithLogger(*slog.Logger)` | `slog.Default()` | lifecycle logs; never changes the global logger |
| `WithShutdownTimeout(d)` | 30s | budget for the whole shutdown phase |
| `WithShutdownDelay(d)` | none | keep serving with readiness failing before shutting down |
| `WithStartTimeout(d)` | none | budget for the whole start phase (cooperative: a `Start` that ignores its ctx overruns it) |
| `WithSignals(sigs...)` | SIGINT, SIGTERM | `WithSignals()` disables signal handling |
| `WithHealthcheckTimeout(d)` | none | per-component bound in `Healthcheck` / `HealthReport` |
| `WithObserver(fn)` | none | called after every Start, Run and Shutdown with an `Event` |
| `WithStartHook(fn)` | none | wraps the start phase (see [Hooks](#hooks-around-start-and-shutdown)) |
| `WithShutdownHook(fn)` | none | wraps the shutdown phase and gets its cause |

After the first signal the default signal behavior is restored, so a second Ctrl+C terminates a
shutdown that hangs. A signal cancels the context with a `*app.SignalError` cause (it matches
`context.Canceled` in `errors.Is`), which is what the `app stopping` log and shutdown hooks show.

## Registration

`Add(component lifecycle.Resource, opts ...AddOption)` registers one component; call it in
dependency order. A component implementing `lifecycle.Runner` is run; every component is shut
down. The only option, `WithReadiness()`, makes the component's health check gate readiness (see
[Health](#health)). To register several parts of one integration as a unit, combine them with
`lifecycle.Group` / `GroupNamed`. `Add` panics on a nil
component (including a typed nil pointer), on a component added twice, and after `Run` — all
programming errors. Duplicates are detected by pointer identity; non-pointer values and pointers to
zero-size types are never treated as duplicates.

Ordering patterns: telemetry first (flushed last), configuration and clients next, then
producers, then consumers and servers (stopped first).

Only **sources of work** — servers, consumers, schedulers — are runners. Runners are stopped
together, so nothing may depend on a runner while it drains. Whatever the runners use while
draining — a producer with a background flush loop, a client with a refresh loop — is a plain
`lifecycle.Resource` (`Starter` for its goroutines): it is shut down only after every `Run` has
returned.

## Health

`Healthcheck(ctx)` reports **readiness**: `ErrNotReady` before `Run`, while starting and from the
moment shutdown is requested; otherwise it runs the `lifecycle.Healthchecker` of every component
added `WithReadiness()` concurrently and joins the failures, each prefixed with the component's
name (`lifecycle.NameOf`). Components added without the option are not checked at all, so a slow
or hanging check of one never delays `/readyz`. `App` implements `lifecycle.Healthchecker`, so it
can back `/readyz` directly.

Readiness is **opt-in**. A failing readiness check takes every instance out of the load balancer
at once, so only the dependencies without which the service cannot answer any request belong in
it — typically the primary database. A cache, a message producer or a consumer that is down
should degrade the service, not take its API offline: add those without the option.

```go
a.Add(db, app.WithReadiness()) // /readyz fails while the database is unreachable
a.Add(cache)                   // reported, never fails /readyz
a.Add(consumer)                // reported; consumers are not load-balanced
```

`HealthReport(ctx)` runs **every** checker, with or without the option, and returns one
`HealthResult{Name, Err, Readiness}` per checker for structured output or a debug endpoint;
`Readiness` tells whether `Err` counts toward `Healthcheck`. Liveness (`/livez`) should not depend
on components: just respond.

## Observing the lifecycle

```go
app.WithObserver(func(ctx context.Context, e app.Event) {
    // e.Phase (PhaseStart, PhaseRun, PhaseShutdown), e.Component, e.Duration, e.Err
    startDuration.Record(ctx, e.Duration.Seconds(), ...)
})
```

Observers are called synchronously and possibly concurrently (Run events come from each runner's
goroutine, and runners are shut down concurrently); keep them fast and safe for concurrent use. A Shutdown event is reported when App
stops waiting — for an abandoned Shutdown that is before the call returns — and the Run event of
an abandoned runner may arrive after `App.Run` has returned. Events do not come in pairs: after a
failed startup every component gets a Shutdown event, including those that never got a Start or
Run event. Start and Shutdown events get the ctx of the phase, with the values of the hooks below.

## Hooks around start and shutdown

An observer runs after a call, so it cannot be the parent of what happens inside it. A hook wraps
a whole phase: `fn` runs before it and may return a ctx derived from its own, whose values reach
every `Start` (or `Shutdown`) and its observer event; `end` is called once the phase is over. That
makes every client span of the startup — a SQL ping, a Redis `PING`, a broker metadata request —
part of one trace:

```go
tracer := otel.Tracer("app")

a := app.New(
    app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
        ctx, span := tracer.Start(ctx, "app.start", trace.WithNewRoot())
        return ctx, func(err error) { endSpan(span, err) }
    }),
    app.WithShutdownHook(func(ctx context.Context, cause error) (context.Context, func(error)) {
        ctx, span := tracer.Start(ctx, "app.shutdown", trace.WithNewRoot(),
            trace.WithAttributes(attribute.String("app.shutdown.cause", cause.Error())))
        return ctx, func(err error) { endSpan(span, err) }
    }),
)
```

Hooks are also the place for logic at the edges of a phase: log the startup duration, tell the
orchestrator the service is ready, deregister from service discovery as the shutdown begins.

- **A hook cannot change the lifecycle.** There is no `next`: App makes every call itself, and
  the hook sees errors read-only. Work that may fail the startup belongs in a component.
- **The returned ctx adds values only.** Its cancellation and deadline cannot be weaker than
  those of the phase (`context.WithoutCancel` keeps only the values); a ctx not derived from the
  hook's (`nil`, `context.Background()`) or already done is ignored with a warning.
- **`end` is called exactly once** for every `fn` that returned:
  - start: `nil` once the app is running (readiness no longer fails because of the state), the
    start error, or the cause of a stop during startup;
  - shutdown: the errors that arose after `fn` — a runner that failed during the shutdown delay
    and the shutdown errors (`ErrShutdownTimeout` included). It does not get the cause again, so
    after a clean stop it gets `nil`.
- **When.** The start hook's ctx carries the start timeout; it is cancelled when the start phase
  ends, so a component must not keep it (see `lifecycle.Starter`). The shutdown hook runs as soon
  as App decides to stop — readiness already fails, runners still serve, before the shutdown delay
  — with a deadline covering the delay and the shutdown timeout. Shutdown hooks run after the
  start hooks' `end`. To tell the delay from the component shutdown inside the phase, App logs
  `app draining before shutdown` when the delay begins and `app drain done, stopping components`
  (with `drained`) when it has run to its end — not when a runner ends it early — both with the
  hooks' ctx (Run's ctx without hooks), so a log bridge puts them on the shutdown span.
- **The shutdown `cause`** (never nil): a signal → `*SignalError`; `Run`'s ctx cancelled →
  `context.Cause(ctx)`; a runner returned → `run <name>: <err>` or `ErrRunnerStopped`; the startup
  failed → `start <name>: <err>`. A ctx done during startup wins over a start error.
- **Nesting and panics.** Repeated options add hooks; the first one added is the outermost (its
  `fn` runs first, its `end` last). A panic in `fn` or `end` is recovered and logged; the phase
  goes on with the previous hook's ctx, and a hook whose `fn` panicked gets no `end`.
- **Synchronous.** Hooks count toward the start timeout and the shutdown budget; keep them fast.
  An abandoned `Shutdown` may still use the ctx after `end`; after a second signal the process
  exits without `end`.
- **No hook around `Run` or `Healthcheck`.** A ctx derived for `Run` would carry, e.g., a span
  into every request the runner handles. If the telemetry provider is itself a component, it is
  shut down before the shutdown hook's `end`: end the span (and flush) from the hook only if the
  provider outlives the app, or accept that the shutdown span is not exported.

## Testing

Pass a context you control and disable signals:

```go
a := app.New(app.WithSignals())
a.Add(component)

ctx, cancel := context.WithCancel(t.Context())
go func() { done <- a.Run(ctx) }()
// ... exercise the app ...
cancel()
```
