package config

import (
	"context"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const (
	// watchJitter is the largest fraction a reconnect delay is randomly
	// reduced by, so many instances do not reconnect in lockstep.
	watchJitter = 0.3

	// maxLoggedPaths caps the changed paths listed in one update log line.
	maxLoggedPaths = 20
)

type watcherConfig struct {
	kv      KV
	parsers parsers
	keys    []string
	base    map[string]any
	initial map[string]map[string]any
	timeout time.Duration
	backoff backoff
	logger  *slog.Logger
	publish func(map[string]any)
}

// backoff computes reconnect delays: initial, doubling up to max, with jitter.
type backoff struct {
	initial time.Duration
	max     time.Duration
}

// delay returns the delay after the given number of consecutive failures
// (starting at 1).
func (b backoff) delay(failures int) time.Duration {
	d := b.initial
	for i := 1; i < failures && d < b.max; i++ {
		if d > b.max/2 { // doubling would pass max (or overflow for a huge max)
			d = b.max

			break
		}

		d *= 2
	}

	d = min(d, b.max)

	return d - time.Duration(float64(d)*watchJitter*rand.Float64()) //nolint:gosec // jitter needs no crypto source
}

// resets reports whether a watch stream that ended was healthy, so the next
// reconnect starts from the initial delay again: it delivered a change after
// its initial state, or it stayed open for at least the maximum delay after
// that state. The initial state alone does not count — every watch delivers
// one, including one that a server cancels right after it opens — nor does
// the wait for it (a cluster without quorum may hang every read until the KV
// timeout).
func (b backoff) resets(changed bool, lasted time.Duration) bool {
	return changed || lasted >= b.max
}

// watcher keeps the last parsed document of every watched key and publishes
// base merged with all of them on every change. Keeping per-key state means
// a key removed from a document disappears from the snapshot on the next
// update.
type watcher struct {
	watcherConfig

	mu    sync.Mutex
	state map[string]map[string]any
}

// newWatcher builds the watcher and publishes the initial snapshot.
func newWatcher(c watcherConfig) *watcher {
	w := &watcher{watcherConfig: c, mu: sync.Mutex{}, state: maps.Clone(c.initial)}
	if w.state == nil {
		w.state = map[string]map[string]any{}
	}

	w.mu.Lock()
	w.publishLocked()
	w.mu.Unlock()

	return w
}

// run watches every key until ctx is done.
func (w *watcher) run(ctx context.Context) {
	var wg sync.WaitGroup

	for _, key := range w.keys {
		wg.Go(func() { w.watchKey(ctx, key) })
	}

	wg.Wait()
}

// watchKey streams changes of key and reconnects with backoff when the stream
// ends. The backoff grows while streams keep failing and resets after a
// healthy one (see backoff.resets).
func (w *watcher) watchKey(ctx context.Context, key string) {
	failures := 0

	for {
		if w.backoff.resets(w.stream(ctx, key, failures)) {
			failures = 0
		}

		if ctx.Err() != nil {
			return
		}

		failures++
		delay := w.backoff.delay(failures)
		w.logger.WarnContext(ctx, "config: watch ended, reconnecting",
			slog.String("key", key), slog.Duration("delay", delay))

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()

			return
		case <-timer.C:
		}
	}
}

// stream opens a watch on key and applies its events until the channel
// closes, an error event arrives or ctx is done. The first event is the key's
// current state (see KV.Watch): it brings the values up to date after New or
// a reconnect. stream reports whether a change arrived after that first
// event and how long the watch was open after it (zero if it never reported
// its state): the wait for the initial state does not count as healthy.
// failures is the number of failed streams before this one (0 on the first
// watch or after a healthy one); it only decides how the start is logged.
func (w *watcher) stream(ctx context.Context, key string, failures int) (bool, time.Duration) {
	// The watch lives only as long as this stream: returning cancels it.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := w.kv.Watch(ctx, key)
	if ch == nil {
		w.logger.WarnContext(ctx, "config: KV returned no watch channel", slog.String("key", key))

		return false, 0
	}

	ev, prev, cur, ok := w.initial(ctx, key, ch)
	if !ok {
		return false, 0
	}

	w.logStart(ctx, key, failures, ev, prev, cur)

	opened := time.Now()
	changed := false

	for {
		var (
			ev KVEvent
			ok bool
		)

		select {
		case <-ctx.Done():
			return changed, time.Since(opened)
		case ev, ok = <-ch:
			if !ok {
				return changed, time.Since(opened)
			}
		}

		if ev.Err != nil {
			w.logger.WarnContext(ctx, "config: watch error", slog.String("key", key), slog.Any("err", ev.Err))

			return changed, time.Since(opened)
		}

		if prev, cur, applied := w.handle(ctx, key, ev); applied {
			w.logUpdate(ctx, key, ev, prev, cur)

			changed = true
		}
	}
}

// logStart logs the start of a watch once its initial state is applied. prev
// and cur are the key's documents before and after that state (equal when
// the state was not applied). After a reconnect it logs one Info line with
// the consecutive failed attempts and the paths the state changed — values
// that changed while the watch was down. On the first watch a state that
// differs from what New loaded is a real update between New and Run and is
// logged like one; the start itself is logged at Debug.
func (w *watcher) logStart(ctx context.Context, key string, failures int, ev KVEvent, prev, cur map[string]any) {
	if failures > 0 {
		attrs := append([]slog.Attr{slog.String("key", key), slog.Int("attempts", failures)},
			changedAttrs(prev, cur)...)
		w.logger.LogAttrs(ctx, slog.LevelInfo, "config: watch resumed", attrs...)

		return
	}

	if len(changedKeys(prev, cur)) > 0 {
		w.logUpdate(ctx, key, ev, prev, cur)
	}

	w.logger.DebugContext(ctx, "config: watching key", slog.String("key", key))
}

// logUpdate logs an applied event at Info: a put with the dotted paths it
// changed (never the values — a document may hold secrets), a delete with the
// key only.
func (w *watcher) logUpdate(ctx context.Context, key string, ev KVEvent, prev, cur map[string]any) {
	if ev.Type == KVEventDelete {
		w.logger.InfoContext(ctx, "config: watched key deleted", slog.String("key", key))

		return
	}

	attrs := append([]slog.Attr{
		slog.String("key", key),
		slog.String("event", "put"),
		slog.Int("bytes", len(ev.Value)),
	}, changedAttrs(prev, cur)...)
	w.logger.LogAttrs(ctx, slog.LevelInfo, "config: watched key updated", attrs...)
}

// changedAttrs returns the changed attribute — the paths that differ between
// prev and cur, capped at maxLoggedPaths — and changed_total when capped.
func changedAttrs(prev, cur map[string]any) []slog.Attr {
	paths, total := changedPaths(prev, cur, maxLoggedPaths)

	attrs := []slog.Attr{slog.Any("changed", paths)}
	if total > len(paths) {
		attrs = append(attrs, slog.Int("changed_total", total))
	}

	return attrs
}

// initial waits for the first event of a watch — the key's current state —
// and applies it. Like every KV read it is bounded by the KV timeout; a watch
// that cannot report the state in time (or reports an error) is reopened with
// backoff, since the values may be stale. It returns the event and the key's
// documents before and after it (both the current one when the event was not
// applied, an invalid document).
func (w *watcher) initial(
	ctx context.Context, key string, ch <-chan KVEvent,
) (KVEvent, map[string]any, map[string]any, bool) {
	var (
		none    KVEvent
		timeout <-chan time.Time
	)

	if w.timeout > 0 {
		timer := time.NewTimer(w.timeout)
		defer timer.Stop()

		timeout = timer.C
	}

	select {
	case <-ctx.Done():
		return none, nil, nil, false
	case <-timeout:
		w.logger.WarnContext(ctx, "config: watch did not report the key's state in time",
			slog.String("key", key), slog.Duration("timeout", w.timeout))

		return none, nil, nil, false
	case ev, ok := <-ch:
		if !ok {
			return none, nil, nil, false
		}

		if ev.Err != nil {
			w.logger.WarnContext(ctx, "config: watch error", slog.String("key", key), slog.Any("err", ev.Err))

			return none, nil, nil, false
		}

		if ev.Type != KVEventPut && ev.Type != KVEventDelete {
			// Breaks the KV.Watch contract: without a state the values
			// may be stale, so the watch is reopened.
			w.logger.ErrorContext(ctx, "config: watch did not start with the key's state",
				slog.String("key", key), slog.Int("type", int(ev.Type)))

			return none, nil, nil, false
		}

		// The initial state is logged by stream (logStart), not as an
		// ordinary update.
		prev, cur, applied := w.handle(ctx, key, ev)
		if !applied {
			cur = w.current(key)
			prev = cur
		}

		return ev, prev, cur, true
	}
}

// handle applies one event and returns the key's documents before and after
// it, and whether it was applied (an invalid document is not).
func (w *watcher) handle(ctx context.Context, key string, ev KVEvent) (map[string]any, map[string]any, bool) {
	switch ev.Type {
	case KVEventDelete:
		cur := map[string]any{}

		return w.apply(key, cur), cur, true
	case KVEventPut:
		parsed, err := w.parsers.parse(ev.Value, key)
		if err != nil {
			w.logger.ErrorContext(ctx, "config: invalid watched document, keeping previous values",
				slog.String("key", key), slog.Any("err", err))

			return nil, nil, false
		}

		return w.apply(key, parsed), parsed, true
	default:
		return nil, nil, false
	}
}

// current returns the stored document of key.
func (w *watcher) current(key string) map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.state[key]
}

// changedPaths returns the sorted dotted paths whose value differs between
// the flat documents old and cur (added, removed or modified), at most limit
// of them, and the number of all changed paths. The slice is never nil, so an
// identical document logs as an empty list.
func changedPaths(old, cur map[string]any, limit int) ([]string, int) {
	paths := changedKeys(old, cur)
	slices.Sort(paths)

	total := len(paths)
	if total > limit {
		paths = paths[:limit]
	}

	if paths == nil {
		paths = []string{}
	}

	return paths, total
}

// apply stores the document of key, publishes and returns the previous
// document of key. Publishing under the lock keeps snapshots in order: a
// stale one never overwrites a newer one.
func (w *watcher) apply(key string, parsed map[string]any) map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()

	prev := w.state[key]
	w.state[key] = parsed
	w.publishLocked()

	return prev
}

func (w *watcher) publishLocked() {
	snap := w.base
	for _, key := range w.keys {
		snap = merge(snap, w.state[key])
	}

	w.publish(snap)
}
