package app

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"time"
)

// SignalError is the shutdown cause when a signal (see WithSignals) stopped
// the app: shutdown hooks get it as their cause, and the stop log records it
// ("app stopping", or "app stopped during startup"). During startup it is
// also context.Cause of the ctx every Start gets, unless that ctx was done
// before the signal (a start hook's ctx cancelled first keeps its own
// cause). The ctx of Run and of Shutdown do not carry it: they are not
// cancelled by the signal itself. It matches context.Canceled in errors.Is,
// like the cause of signal.NotifyContext.
type SignalError struct {
	Signal os.Signal
}

func (e *SignalError) Error() string { return "app: received signal " + e.Signal.String() }

// Is reports whether target is context.Canceled: a signal is a cancellation.
func (e *SignalError) Is(target error) bool {
	return target == context.Canceled
}

// WithStartHook adds a hook around the start phase, e.g. to trace the startup
// as one operation or to log how long it took. Repeated options add hooks;
// the first one added is the outermost.
//
// fn is called before the first Start with a ctx that carries the start
// timeout (WithStartTimeout) and the cancellation of Run's ctx and signals.
// The ctx it returns must be derived from that ctx: its values reach every
// Start and every Start observer event, while App keeps the cancellation and
// the deadline of the original — a returned ctx can make neither weaker. A
// ctx that is not derived from it (nil, context.Background()) or that is
// already done is ignored with a warning. end, if not nil, is called exactly
// once for every fn that returned, when the start phase is over:
//
//   - after a successful startup with nil, once the app is running
//     (Healthcheck no longer returns ErrNotReady because of the state);
//   - after a failed startup with the start error;
//   - after a stop during startup (Run's ctx cancelled, a signal) with its
//     cause, see WithShutdownHook.
//
// The ctx is cancelled before end is called, so a component must not keep
// it for work that outlives Start (see lifecycle.Starter). fn and end run
// synchronously: the time they take counts toward the start timeout, and a
// blocking hook delays the startup. A hook cannot fail or skip the startup;
// work that may fail it belongs in a component. A panic in fn or end is
// recovered and logged; the phase goes on with the ctx it had before that
// hook, and a hook whose fn panicked gets no end call.
func WithStartHook(fn func(ctx context.Context) (context.Context, func(err error))) Option {
	return func(a *App) {
		if fn != nil {
			a.startHooks = append(a.startHooks, fn)
		}
	}
}

// WithShutdownHook adds a hook around the shutdown phase, e.g. to trace the
// shutdown as one operation or to deregister from service discovery when it
// begins. Repeated options add hooks; the first one added is the outermost.
//
// fn is called as soon as App decides to stop, after readiness starts
// failing and before the shutdown delay (WithShutdownDelay), so the delay is
// part of the phase. cause is why the app stops, never nil:
//
//   - a signal: *SignalError;
//   - Run's ctx cancelled: context.Cause of that ctx;
//   - a runner returned: "run <name>: <err>", or ErrRunnerStopped for an
//     early nil;
//   - the startup failed: the start error, "start <name>: <err>".
//
// A ctx done during startup is a clean stop whatever the starters returned,
// so its cause wins over a start error. When a runner returns while ctx is
// done, its error is the cause if it is a failure, ctx's cause otherwise.
//
// fn's ctx carries the values of Run's ctx, no cancellation, and a deadline
// covering the shutdown delay and the shutdown timeout. As with
// WithStartHook, the returned ctx must be derived from it; its values reach
// every Shutdown and every Shutdown observer event, never Run. end, if not
// nil, is called exactly once for every fn that returned, when the shutdown
// is over, with the errors that arose after fn: a runner that failed during
// the delay, and the shutdown errors (including ErrShutdownTimeout). end
// does not get the cause again, so after a clean stop it gets nil; Run
// returns the cause, if it is a failure, joined with that error.
//
// The shutdown hooks run after the start hooks' end. fn and end run
// synchronously and count toward the shutdown budget. A Shutdown or Run
// abandoned at the deadline, and its observer event, may still use the ctx
// after end was called. After a second signal the process exits and end is
// not called. Panics are handled as in WithStartHook.
func WithShutdownHook(fn func(ctx context.Context, cause error) (context.Context, func(err error))) Option {
	return func(a *App) {
		if fn != nil {
			a.shutdownHooks = append(a.shutdownHooks, fn)
		}
	}
}

// hookFunc is a start hook, or a shutdown hook with its cause bound.
type hookFunc func(ctx context.Context) (context.Context, func(error))

// hookMarkerKey is the key of the value App puts into the ctx it passes to
// hooks, to recognize a returned ctx derived from it.
type hookMarkerKey struct{}

// enterHooks calls hooks in order, each with the ctx the previous one
// returned, and returns the ctx of the phase and its end. end cancels every
// ctx built here and calls the end of every hook in reverse order; it must
// be called exactly once.
func (a *App) enterHooks(ctx context.Context, phase string, hooks []hookFunc) (context.Context, func(error)) {
	if len(hooks) == 0 {
		return ctx, func(error) {}
	}

	marker := new(int)
	cur := context.WithValue(ctx, hookMarkerKey{}, marker)

	var (
		ends     []func(error)
		releases []func()
	)

	for _, fn := range hooks {
		got, end, ok := a.callHook(cur, phase, fn)
		if !ok {
			continue
		}

		if end != nil {
			ends = append(ends, end)
		}

		if a.usable(cur, got, marker, phase) {
			bound, release := bind(got, cur)
			releases = append(releases, release)
			cur = bound //nolint:fatcontext // each hook wraps the ctx of the previous one, by design
		}
	}

	return cur, func(err error) {
		for _, release := range slices.Backward(releases) {
			release()
		}

		for _, end := range slices.Backward(ends) {
			a.callEnd(ctx, phase, end, err)
		}
	}
}

// usable reports whether got, returned by a hook called with cur, may become
// the phase ctx: it must be derived from cur (carry marker) and not be done
// while cur is not. Otherwise it logs why it is ignored.
func (a *App) usable(cur, got context.Context, marker *int, phase string) bool {
	switch {
	case got == nil || got.Value(hookMarkerKey{}) != marker:
		a.Logger().WarnContext(cur, "app: "+phase+" hook returned a context not derived from its ctx; ignored")

		return false
	case got.Err() != nil && cur.Err() == nil:
		a.Logger().WarnContext(cur, "app: "+phase+" hook returned a context that is already done; ignored")

		return false
	default:
		return true
	}
}

// callHook calls fn; ok is false if it panicked.
func (a *App) callHook(ctx context.Context, phase string, hook hookFunc) (context.Context, func(error), bool) {
	var (
		got context.Context
		end func(error)
		ok  bool
	)

	func() {
		defer func() {
			if p := recover(); p != nil {
				a.Logger().ErrorContext(ctx, "app: "+phase+" hook panicked", slog.Any("panic", p))
			}
		}()

		got, end = hook(ctx) //nolint:fatcontext // the hook's result, not a ctx built in a loop
		ok = true
	}()

	return got, end, ok
}

// callEnd calls the end of a hook, recovering a panic.
func (a *App) callEnd(ctx context.Context, phase string, end func(error), err error) {
	defer func() {
		if p := recover(); p != nil {
			a.Logger().ErrorContext(ctx, "app: "+phase+" hook end panicked", slog.Any("panic", p))
		}
	}()

	end(err)
}

// bind returns a ctx with the values of got that is done when got or parent
// is done, with a deadline no later than parent's, so a ctx returned by a
// hook can make neither the cancellation nor the deadline weaker. When
// parent's deadline passes, the ctx ends with context.DeadlineExceeded (its
// own deadline), not with context.Canceled. release must be called once the
// phase is over.
func bind(got, parent context.Context) (context.Context, func()) {
	ctx := got
	cancelDeadline := context.CancelFunc(func() {})

	if d, ok := parent.Deadline(); ok {
		if own, ok := got.Deadline(); !ok || d.Before(own) {
			ctx, cancelDeadline = context.WithDeadline(ctx, d)
		}
	}

	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(parent, func() {
		// At parent's deadline ctx's own deadline ends it, with the same
		// error; cancelling here would race it with context.Canceled. A
		// custom deadline cause of parent (context.WithTimeoutCause) is not
		// carried over: ctx's cause is context.DeadlineExceeded.
		if errors.Is(parent.Err(), context.DeadlineExceeded) {
			if _, ok := parent.Deadline(); ok {
				return
			}
		}

		cancel(context.Cause(parent))
	})

	return ctx, func() {
		stop()
		cancel(nil)
		cancelDeadline()
	}
}

// stopping is the part of a stop that the shutdown hooks own: the ctx they
// derived (nil without hooks), the deadline App gave them, and their end.
type stopping struct {
	ctx      context.Context //nolint:containedctx // the values of the shutdown phase
	deadline time.Time
	end      func(error)
}

// logCtx is the ctx to log the shutdown phase with: the hooks' ctx, or ctx
// (Run's) when there are no hooks.
func (s *stopping) logCtx(ctx context.Context) context.Context {
	if s.ctx != nil {
		return s.ctx
	}

	return ctx
}

// beginStop marks the app as stopping and calls the shutdown hooks with
// cause. delay is the shutdown delay that follows (zero when there is none).
func (a *App) beginStop(ctx context.Context, cause error, delay time.Duration) *stopping {
	a.state.Store(int32(stateStopping))

	if len(a.shutdownHooks) == 0 {
		return &stopping{end: func(error) {}} //nolint:exhaustruct_v5 // no hooks: no ctx, no deadline
	}

	deadline := time.Now().Add(delay + a.shutdownBudget())
	base, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)

	hooks := make([]hookFunc, len(a.shutdownHooks))
	for i, hook := range a.shutdownHooks {
		hooks[i] = func(ctx context.Context) (context.Context, func(error)) { return hook(ctx, cause) }
	}

	phaseCtx, end := a.enterHooks(base, "shutdown", hooks)

	return &stopping{ctx: phaseCtx, deadline: deadline, end: func(err error) {
		cancel()
		end(err)
	}}
}
