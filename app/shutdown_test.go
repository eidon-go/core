package app_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/app"
)

// barrierServer's Shutdown waits until every server sharing the barrier is
// in Shutdown: it completes only if the runners are shut down concurrently.
type barrierServer struct {
	*server

	barrier *sync.WaitGroup
}

func (s *barrierServer) Shutdown(ctx context.Context) error {
	s.barrier.Done()

	released := make(chan struct{})

	go func() {
		s.barrier.Wait()
		close(released)
	}()

	select {
	case <-released:
		return s.server.Shutdown(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestShutdown_RunnersConcurrently(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	barrier := &sync.WaitGroup{}
	barrier.Add(2)

	first := &barrierServer{server: newServer("first", rec), barrier: barrier}
	second := &barrierServer{server: newServer("second", rec), barrier: barrier}

	a := newApp(app.WithShutdownTimeout(10 * time.Second))
	addAll(a, first, second)

	ctx, cancel := context.WithCancel(t.Context())
	done := runAsync(ctx, a)

	<-first.running
	<-second.running
	cancel()

	require.NoError(t, wait(t, done), "sequential shutdown would deadlock on the barrier until the timeout")
	assert.ElementsMatch(t, []string{"shutdown first", "shutdown second"}, rec.list())
}

// forceClosedServer drains on ctx cancellation until Shutdown force-closes it
// at the deadline; Run then returns a moment after Shutdown — like a server
// whose serve loop notices the closed connections.
type forceClosedServer struct {
	running chan struct{}
	forced  chan struct{}
	once    sync.Once
}

func (s *forceClosedServer) Run(ctx context.Context) error {
	close(s.running)
	<-ctx.Done()
	<-s.forced
	time.Sleep(5 * time.Millisecond) // the serve loop winds down after the force-close

	return nil
}

func (s *forceClosedServer) Shutdown(ctx context.Context) error {
	<-ctx.Done()
	s.once.Do(func() { close(s.forced) })

	return ctx.Err()
}

func TestShutdown_RunnerReturningAfterForceCloseIsNotStuck(t *testing.T) {
	t.Parallel()

	srv := &forceClosedServer{running: make(chan struct{}), forced: make(chan struct{})}

	a := newApp(app.WithShutdownTimeout(20 * time.Millisecond))
	a.Add(srv)

	ctx, cancel := context.WithCancel(t.Context())
	done := runAsync(ctx, a)

	<-srv.running
	cancel()

	err := wait(t, done)
	require.ErrorIs(t, err, app.ErrShutdownTimeout, "the forced Shutdown is reported")
	assert.NotContains(t, err.Error(), "still running", "Run returned within the force-close grace")
}

// ctxWorker follows the contract by stopping when its ctx is cancelled.
type ctxWorker struct {
	running  chan struct{}
	returned atomic.Bool
}

func newCtxWorker() *ctxWorker { return &ctxWorker{running: make(chan struct{})} }

func (w *ctxWorker) Run(ctx context.Context) error {
	close(w.running)
	<-ctx.Done()
	w.returned.Store(true)

	return nil
}

func (w *ctxWorker) Shutdown(context.Context) error { return nil }

// The shutdown delay must keep contract-following runners running: they stop
// only when shutdown starts, after the delay.
func TestShutdownDelay_KeepsRunnersRunning(t *testing.T) {
	t.Parallel()

	w := newCtxWorker()

	a := newApp(app.WithShutdownDelay(300 * time.Millisecond))
	a.Add(w)

	ctx, cancel := context.WithCancel(t.Context())
	done := runAsync(ctx, a)

	<-w.running
	cancel()

	eventually(t, func() bool { return errors.Is(a.Healthcheck(t.Context()), app.ErrNotReady) })
	time.Sleep(100 * time.Millisecond)
	assert.False(t, w.returned.Load(), "runner must keep running during the delay")

	require.NoError(t, wait(t, done))
	assert.True(t, w.returned.Load())
}

func TestShutdownDelay_EndsWhenRunnerFails(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	fail := make(chan struct{})
	r := &failOnSignal{fail: fail, err: errBoom}

	a := newApp(app.WithShutdownDelay(time.Hour))
	a.Add(r)

	ctx, cancel := context.WithCancel(t.Context())
	done := runAsync(ctx, a)

	eventually(t, func() bool { return a.Healthcheck(t.Context()) == nil })
	cancel()
	eventually(t, func() bool { return errors.Is(a.Healthcheck(t.Context()), app.ErrNotReady) })
	close(fail)

	require.ErrorIs(t, wait(t, done), errBoom)
}

type runKey struct{}

// ctxRecord is a log record with the ctx values the drain tests look at.
type ctxRecord struct {
	msg   string
	attrs map[string]slog.Value
	hook  any // hookKey value: set by a shutdown hook
	run   any // runKey value: set in Run's ctx
}

// ctxHandler is a slog.Handler that records every record with the values of
// its ctx.
type ctxHandler struct {
	mu      sync.Mutex
	records []ctxRecord
}

func (h *ctxHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *ctxHandler) Handle(ctx context.Context, r slog.Record) error {
	rec := ctxRecord{
		msg:   r.Message,
		attrs: map[string]slog.Value{},
		hook:  ctx.Value(hookKey{}),
		run:   ctx.Value(runKey{}),
	}

	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value

		return true
	})

	h.mu.Lock()
	defer h.mu.Unlock()

	h.records = append(h.records, rec)

	return nil
}

func (h *ctxHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *ctxHandler) WithGroup(string) slog.Handler { return h }

func (h *ctxHandler) list() []ctxRecord {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]ctxRecord(nil), h.records...)
}

func (h *ctxHandler) find(msg string) (ctxRecord, bool) {
	for _, rec := range h.list() {
		if rec.msg == msg {
			return rec, true
		}
	}

	return ctxRecord{}, false
}

func (h *ctxHandler) messages() []string {
	records := h.list()
	msgs := make([]string, 0, len(records))

	for _, rec := range records {
		msgs = append(msgs, rec.msg)
	}

	return msgs
}

const (
	msgDraining  = "app draining before shutdown"
	msgDrainDone = "app drain done, stopping components"
)

// The shutdown delay is logged at its start and, when it runs to its end, at
// its end, with the ctx of the shutdown phase: the hooks' ctx if there are
// hooks, Run's ctx otherwise.
func TestShutdownDelay_DrainLogs(t *testing.T) {
	t.Parallel()

	const short = 50 * time.Millisecond

	tests := []struct {
		name     string
		delay    time.Duration
		hook     bool // a shutdown hook puts hookKey into the phase ctx
		fail     bool // a runner fails during the delay
		wantHook any
	}{
		{name: "delay ends", delay: short, hook: false, fail: false, wantHook: nil},
		{name: "delay ends with hook", delay: short, hook: true, fail: false, wantHook: "phase"},
		{name: "runner fails during delay", delay: time.Hour, hook: false, fail: true, wantHook: nil},
		{name: "runner fails during delay with hook", delay: time.Hour, hook: true, fail: true, wantHook: "phase"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := &ctxHandler{}
			opts := []app.Option{
				app.WithLogger(slog.New(handler)),
				app.WithShutdownDelay(tt.delay),
			}

			if tt.hook {
				opts = append(
					opts,
					app.WithShutdownHook(func(ctx context.Context, _ error) (context.Context, func(error)) {
						return context.WithValue(ctx, hookKey{}, "phase"), nil
					}),
				)
			}

			errBoom := errors.New("boom")
			fail := make(chan struct{})
			a := newApp(opts...)
			a.Add(&failOnSignal{fail: fail, err: errBoom})

			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), runKey{}, "run"))
			done := runAsync(ctx, a)

			eventually(t, func() bool { return a.Healthcheck(t.Context()) == nil })
			cancel()

			if tt.fail {
				eventually(t, func() bool {
					_, ok := handler.find(msgDraining)

					return ok
				})
				close(fail)
				require.ErrorIs(t, wait(t, done), errBoom)
			} else {
				require.NoError(t, wait(t, done))
			}

			draining, ok := handler.find(msgDraining)
			require.True(t, ok, "the start of the delay is logged")
			assert.Equal(t, tt.delay, draining.attrs["delay"].Duration())
			assert.Equal(t, tt.wantHook, draining.hook)
			assert.Equal(t, "run", draining.run, "the phase ctx carries Run's values")

			drainDone, ok := handler.find(msgDrainDone)
			if tt.fail {
				assert.False(t, ok, "the end of the delay is not logged when a runner ends it")

				return
			}

			require.True(t, ok, "the end of the delay is logged")
			assert.GreaterOrEqual(t, drainDone.attrs["drained"].Duration(), tt.delay)
			assert.Equal(t, tt.wantHook, drainDone.hook)
			assert.Equal(t, "run", drainDone.run)

			msgs := handler.messages()
			assert.Less(t, slices.Index(msgs, msgDraining), slices.Index(msgs, msgDrainDone))
			assert.Less(t, slices.Index(msgs, msgDrainDone), slices.Index(msgs, "app stopped"))
		})
	}
}

type failOnSignal struct {
	fail chan struct{}
	err  error
}

func (f *failOnSignal) Run(ctx context.Context) error {
	select {
	case <-f.fail:
		return f.err
	case <-ctx.Done():
		return nil
	}
}

func (f *failOnSignal) Shutdown(context.Context) error { return nil }

// lazyClient sets its client in Start and dereferences it in Shutdown: it
// assumes Shutdown never follows a failed or skipped Start.
type lazyClient struct{ conn *struct{ open bool } }

func (l *lazyClient) Name() string { return "lazy" }

func (l *lazyClient) Start(context.Context) error {
	l.conn = &struct{ open bool }{open: true}

	return nil
}

func (l *lazyClient) Shutdown(context.Context) error {
	l.conn.open = false

	return nil
}

// A component that panics in Shutdown after a failed startup does not crash
// the process or hide the start error, and the others are still shut down.
func TestRun_PanickingShutdownAfterFailedStartIsReported(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	errStart := errors.New("no connection")
	first := &resource{name: "first", rec: rec}
	failing := &starter{resource: resource{name: "failing", rec: rec}, startErr: errStart}

	a := newApp()
	addAll(a, first, failing, &lazyClient{})

	err := wait(t, runAsync(t.Context(), a))
	require.ErrorIs(t, err, errStart)
	require.ErrorIs(t, err, app.ErrShutdownPanicked)
	require.ErrorContains(t, err, "shutdown lazy")
	assert.Contains(t, rec.list(), "shutdown first")
}
