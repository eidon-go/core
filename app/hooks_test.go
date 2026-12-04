package app_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/app"
	"github.com/eidon-go/core/lifecycle"
)

type hookKey struct{}

var errStop = errors.New("deploy")

// hookCalls records the calls of hooks and what they saw.
type hookCalls struct {
	mu    sync.Mutex
	calls []string
	ends  map[string][]error // end errors per hook name
	cause map[string]error   // shutdown cause per hook name
}

func newHookCalls() *hookCalls {
	return &hookCalls{ends: map[string][]error{}, cause: map[string]error{}}
}

func (h *hookCalls) add(call string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.calls = append(h.calls, call)
}

func (h *hookCalls) list() []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]string(nil), h.calls...)
}

func (h *hookCalls) endErrs(name string) []error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]error(nil), h.ends[name]...)
}

func (h *hookCalls) causeOf(name string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.cause[name]
}

// start returns a start hook named name that adds hookKey=name to ctx.
func (h *hookCalls) start(name string) app.Option {
	return app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
		h.add("start " + name)

		return context.WithValue(ctx, hookKey{}, name), func(err error) {
			h.mu.Lock()
			defer h.mu.Unlock()

			h.calls = append(h.calls, "end start "+name)
			h.ends["start "+name] = append(h.ends["start "+name], err)
		}
	})
}

// shutdown returns a shutdown hook named name that adds hookKey=name to ctx.
func (h *hookCalls) shutdown(name string) app.Option {
	return app.WithShutdownHook(func(ctx context.Context, cause error) (context.Context, func(error)) {
		h.mu.Lock()
		h.calls = append(h.calls, "shutdown "+name)
		h.cause[name] = cause
		h.mu.Unlock()

		return context.WithValue(ctx, hookKey{}, name), func(err error) {
			h.mu.Lock()
			defer h.mu.Unlock()

			h.calls = append(h.calls, "end shutdown "+name)
			h.ends["shutdown "+name] = append(h.ends["shutdown "+name], err)
		}
	})
}

// ctxSpy is a Starter and Resource that keeps the ctx of its calls.
type ctxSpy struct {
	mu       sync.Mutex
	startCtx context.Context //nolint:containedctx // inspected by the test
	shutCtx  context.Context //nolint:containedctx // inspected by the test
	startErr error
	block    bool // Start blocks until ctx is done
	entered  chan struct{}
}

func (s *ctxSpy) Start(ctx context.Context) error {
	s.mu.Lock()
	s.startCtx = ctx
	s.mu.Unlock()

	if s.block {
		close(s.entered)
		<-ctx.Done()

		return ctx.Err()
	}

	return s.startErr
}

func (s *ctxSpy) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.shutCtx = ctx

	return nil
}

// ctxs returns the ctx of Start and the ctx of Shutdown.
func (s *ctxSpy) ctxs() (context.Context, context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.startCtx, s.shutCtx
}

// runCtxSpy is a Runner that keeps the ctx of Run and returns runErr when
// fail is closed, or nil once it is shut down.
type runCtxSpy struct {
	mu      sync.Mutex
	ctx     context.Context //nolint:containedctx // inspected by the test
	running chan struct{}
	fail    chan struct{}
	runErr  error
	stop    chan struct{}
	once    sync.Once
}

func newRunCtxSpy() *runCtxSpy {
	return &runCtxSpy{running: make(chan struct{}), fail: make(chan struct{}), stop: make(chan struct{})}
}

func (r *runCtxSpy) Run(ctx context.Context) error {
	r.mu.Lock()
	r.ctx = ctx
	r.mu.Unlock()
	close(r.running)

	select {
	case <-r.fail:
		return r.runErr
	case <-r.stop:
		return nil
	}
}

func (r *runCtxSpy) Shutdown(context.Context) error {
	r.once.Do(func() { close(r.stop) })

	return nil
}

func (r *runCtxSpy) runCtx() context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.ctx
}

func TestHooks_WrapPhases(t *testing.T) {
	t.Parallel()

	calls := newHookCalls()
	spy := &ctxSpy{}
	runner := newRunCtxSpy()

	var (
		mu       sync.Mutex
		observed = map[app.Phase]any{}
		a        *app.App // used by a hook
	)

	a = newApp(
		calls.start("outer"), calls.start("inner"),
		calls.shutdown("outer"), calls.shutdown("inner"),
		app.WithObserver(func(ctx context.Context, e app.Event) {
			mu.Lock()
			defer mu.Unlock()

			observed[e.Phase] = ctx.Value(hookKey{})
		}),
		app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
			return ctx, func(error) {
				assert.NoError(t, a.Healthcheck(t.Context()), "the app is running when the start phase ends")
			}
		}),
	)
	a.Add(spy)
	a.Add(runner)

	ctx, cancel := context.WithCancelCause(t.Context())
	done := runAsync(ctx, a)

	<-runner.running
	cancel(errStop)
	require.NoError(t, wait(t, done))

	assert.Equal(t, []string{
		"start outer", "start inner", "end start inner", "end start outer",
		"shutdown outer", "shutdown inner", "end shutdown inner", "end shutdown outer",
	}, calls.list())

	startCtx, shutCtx := spy.ctxs()
	assert.Equal(t, "inner", startCtx.Value(hookKey{}), "Start gets the innermost hook's ctx")
	require.Error(t, startCtx.Err(), "the start ctx is cancelled once the start phase is over")
	assert.Equal(t, "inner", shutCtx.Value(hookKey{}), "Shutdown gets the innermost hook's ctx")
	assert.Nil(t, runner.runCtx().Value(hookKey{}), "Run never gets a hook's ctx")

	mu.Lock()
	assert.Equal(t, "inner", observed[app.PhaseStart])
	assert.Equal(t, "inner", observed[app.PhaseShutdown])
	assert.Nil(t, observed[app.PhaseRun])
	mu.Unlock()

	assert.Equal(t, []error{nil}, calls.endErrs("start outer"))
	assert.Equal(t, []error{nil}, calls.endErrs("shutdown outer"))
	assert.ErrorIs(t, calls.causeOf("outer"), errStop)
}

func TestHooks_EveryPath(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")

	tests := []struct {
		name string
		// setup registers the components and returns the ctx for Run and a
		// function that triggers the stop once Run is running (may be nil).
		setup     func(t *testing.T, a *app.App) (context.Context, func())
		runErr    error // errors.Is on Run's result; nil: Run returns nil
		startEnd  error // errors.Is on the start end's error; nil: nil
		cause     error // errors.Is on the shutdown cause
		shutEnd   error // errors.Is on the shutdown end's error; nil: nil
		notRunner bool
	}{
		{
			name: "ctx cancelled while running",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				r := newRunCtxSpy()
				a.Add(r)

				ctx, cancel := context.WithCancelCause(t.Context())

				return ctx, func() {
					<-r.running
					cancel(errStop)
				}
			},
			cause: errStop,
		},
		{
			name: "runner failed",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				r := newRunCtxSpy()
				r.runErr = errBoom
				a.Add(r)

				return t.Context(), func() {
					<-r.running
					close(r.fail)
				}
			},
			runErr: errBoom,
			cause:  errBoom,
		},
		{
			name: "runner stopped early",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				r := newRunCtxSpy()
				a.Add(r)

				return t.Context(), func() {
					<-r.running
					close(r.fail) // returns runErr == nil
				}
			},
			runErr: app.ErrRunnerStopped,
			cause:  app.ErrRunnerStopped,
		},
		{
			name: "start failed",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				a.Add(&ctxSpy{startErr: errBoom})

				return t.Context(), nil
			},
			runErr:   errBoom,
			startEnd: errBoom,
			cause:    errBoom,
		},
		{
			name: "stopped during startup",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				spy := &ctxSpy{block: true, entered: make(chan struct{})}
				a.Add(spy)

				ctx, cancel := context.WithCancelCause(t.Context())

				return ctx, func() {
					<-spy.entered
					cancel(errStop)
				}
			},
			startEnd: errStop,
			cause:    errStop,
		},
		{
			name: "shutdown timed out",
			setup: func(t *testing.T, a *app.App) (context.Context, func()) {
				t.Helper()

				a.Add(&resource{name: "stuck", rec: &recorder{}, hang: true})

				return cancelled(t), nil
			},
			runErr:   app.ErrShutdownTimeout,
			startEnd: context.Canceled, // ctx was done before the startup
			cause:    context.Canceled,
			shutEnd:  app.ErrShutdownTimeout,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			calls := newHookCalls()
			a := newApp(calls.start("h"), calls.shutdown("h"), app.WithShutdownTimeout(50*time.Millisecond))
			ctx, trigger := tt.setup(t, a)

			done := runAsync(ctx, a)

			if trigger != nil {
				trigger()
			}

			err := wait(t, done)
			if tt.runErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.runErr)
			}

			assertEnd(t, calls.endErrs("start h"), tt.startEnd)
			require.ErrorIs(t, calls.causeOf("h"), tt.cause)
			assertEnd(t, calls.endErrs("shutdown h"), tt.shutEnd)
			assert.Equal(t, []string{"start h", "end start h", "shutdown h", "end shutdown h"}, calls.list())
		})
	}
}

// assertEnd checks that end was called exactly once, with nil or an error
// matching want.
func assertEnd(t *testing.T, got []error, want error) {
	t.Helper()

	require.Len(t, got, 1, "end is called exactly once")

	if want == nil {
		require.NoError(t, got[0])
	} else {
		require.ErrorIs(t, got[0], want)
	}
}

// The shutdown hook runs when App decides to stop: before the shutdown delay
// and while runners still serve. A runner that fails during the delay is
// reported to end, which does not get the cause again.
func TestShutdownHook_BeforeDelay(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	runner := newRunCtxSpy()
	runner.runErr = errBoom

	var (
		ready   error
		endErrs []error
		mu      sync.Mutex
		a       *app.App // used by the hook
	)

	a = newApp(
		app.WithShutdownDelay(time.Hour), // ended by the runner that fails
		app.WithShutdownHook(func(ctx context.Context, _ error) (context.Context, func(error)) {
			mu.Lock()
			ready = a.Healthcheck(ctx)
			mu.Unlock()

			select {
			case <-runner.stop:
				t.Error("the runner was shut down before the shutdown hook")
			default:
			}

			close(runner.fail) // fails during the delay

			return ctx, func(err error) {
				mu.Lock()
				defer mu.Unlock()

				endErrs = append(endErrs, err)
			}
		}),
	)
	a.Add(runner)

	ctx, cancel := context.WithCancelCause(t.Context())
	done := runAsync(ctx, a)

	<-runner.running
	cancel(errStop)

	require.ErrorIs(t, wait(t, done), errBoom)

	mu.Lock()
	defer mu.Unlock()

	require.ErrorIs(t, ready, app.ErrNotReady, "readiness fails before the hook runs")
	require.Len(t, endErrs, 1)
	require.ErrorIs(t, endErrs[0], errBoom)
	require.NotErrorIs(t, endErrs[0], errStop)
}

// A returned ctx can make neither the cancellation nor the deadline weaker:
// context.WithoutCancel keeps the values only.
func TestHooks_ReturnedContextCannotWeaken(t *testing.T) {
	t.Parallel()

	spy := &ctxSpy{block: true, entered: make(chan struct{})}
	a := newApp(
		app.WithStartTimeout(50*time.Millisecond),
		app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
			return context.WithoutCancel(context.WithValue(ctx, hookKey{}, "start")), nil
		}),
		app.WithShutdownHook(func(ctx context.Context, _ error) (context.Context, func(error)) {
			return context.WithoutCancel(context.WithValue(ctx, hookKey{}, "shutdown")), nil
		}),
	)
	a.Add(spy)

	err := a.Run(t.Context())
	require.ErrorIs(t, err, context.DeadlineExceeded, "the start timeout still applies, as a deadline")
	require.NotErrorIs(t, err, context.Canceled)

	startCtx, shutCtx := spy.ctxs()
	assert.Equal(t, "start", startCtx.Value(hookKey{}))
	assert.Equal(t, "shutdown", shutCtx.Value(hookKey{}))

	_, ok := shutCtx.Deadline()
	assert.True(t, ok, "Shutdown keeps the shutdown deadline")
}

// The start hooks' time counts toward the start timeout, also when no
// Starter is registered to notice it expired: the startup fails.
func TestStartHook_CountsTowardStartTimeout(t *testing.T) {
	t.Parallel()

	var endErrs []error

	runner := newRunCtxSpy()
	a := newApp(
		app.WithStartTimeout(20*time.Millisecond),
		app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
			<-ctx.Done()

			return ctx, func(err error) { endErrs = append(endErrs, err) }
		}),
	)
	a.Add(runner)

	require.ErrorIs(t, a.Run(t.Context()), context.DeadlineExceeded)
	require.Len(t, endErrs, 1)
	require.ErrorIs(t, endErrs[0], context.DeadlineExceeded)

	select {
	case <-runner.running:
		t.Fatal("the runner ran after a failed startup")
	default:
	}
}

// A ctx not derived from the hook's ctx, or one that is already done, is
// ignored with a warning; end is still called.
func TestHooks_IgnoredContexts(t *testing.T) {
	t.Parallel()

	tests := map[string]func(ctx context.Context) context.Context{
		"nil":        func(context.Context) context.Context { return nil },
		"background": func(context.Context) context.Context { return context.Background() },
		"done": func(ctx context.Context) context.Context {
			ctx, cancel := context.WithCancel(ctx)
			cancel()

			return ctx
		},
	}

	for name, returned := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var (
				buf  syncBuffer
				ends int
			)

			spy := &ctxSpy{}
			runner := newRunCtxSpy()
			a := newApp(
				app.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))),
				app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
					return returned(ctx), func(error) { ends++ }
				}),
			)
			a.Add(spy)
			a.Add(runner)

			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), hookKey{}, "caller"))
			done := runAsync(ctx, a)

			<-runner.running
			cancel()
			require.NoError(t, wait(t, done), "the startup was not affected")

			startCtx, _ := spy.ctxs()
			assert.Equal(t, "caller", startCtx.Value(hookKey{}), "Start got the original ctx")
			assert.Equal(t, 1, ends)
			assert.Contains(t, buf.String(), "app: start hook returned a context")
		})
	}
}

// A panic in fn or end is recovered: the phase goes on with the ctx the
// previous hook returned, the hook whose fn panicked gets no end, and the
// other ends still run.
func TestHooks_Panics(t *testing.T) {
	t.Parallel()

	calls := newHookCalls()
	spy := &ctxSpy{}

	var buf syncBuffer

	a := newApp(
		app.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))),
		calls.start("outer"),
		app.WithStartHook(func(context.Context) (context.Context, func(error)) { panic("fn") }),
		app.WithStartHook(func(ctx context.Context) (context.Context, func(error)) {
			return ctx, func(error) { panic("end") }
		}),
		calls.shutdown("outer"),
		app.WithShutdownHook(func(context.Context, error) (context.Context, func(error)) { panic("fn") }),
	)
	a.Add(spy)

	require.NoError(t, a.Run(cancelled(t)))

	startCtx, shutCtx := spy.ctxs()
	assert.Nil(t, startCtx, "Start is skipped when ctx is done")
	assert.Equal(t, "outer", shutCtx.Value(hookKey{}))
	assert.Equal(t, []string{"start outer", "end start outer", "shutdown outer", "end shutdown outer"}, calls.list())
	assert.Contains(t, buf.String(), "app: start hook panicked")
	assert.Contains(t, buf.String(), "app: start hook end panicked")
	assert.Contains(t, buf.String(), "app: shutdown hook panicked")
}

func TestSignalError(t *testing.T) {
	t.Parallel()

	err := &app.SignalError{Signal: syscall.SIGTERM}

	assert.Equal(t, "app: received signal terminated", err.Error())
	require.ErrorIs(t, err, context.Canceled, "a signal is a cancellation")
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

// A signal stops the app with a *SignalError cause. SIGUSR2 is used by this
// test only: signals are process-wide.
func TestShutdownHook_SignalCause(t *testing.T) {
	t.Parallel()

	calls := newHookCalls()
	runner := newRunCtxSpy()
	a := newApp(app.WithSignals(syscall.SIGUSR2), calls.shutdown("h"))
	a.Add(runner)

	done := runAsync(t.Context(), a)

	<-runner.running
	require.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGUSR2))
	require.NoError(t, wait(t, done))

	var sigErr *app.SignalError

	require.ErrorAs(t, calls.causeOf("h"), &sigErr)
	assert.Equal(t, syscall.SIGUSR2, sigErr.Signal)
	assert.Equal(t, []error{nil}, calls.endErrs("shutdown h"))
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

var _ lifecycle.Starter = (*ctxSpy)(nil)
