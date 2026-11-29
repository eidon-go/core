package middleware

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// logInterval is the shortest time between two log entries of one rule and
// kind: an attack or an outage logs a summary, not every request.
const logInterval = 10 * time.Second

// Log kinds.
const (
	kindStoreError   = "store error"
	kindInvalidLimit = "invalid limit"
	kindShadowed     = "shadowed"
)

// logThrottle logs at most one entry per rule and kind every logInterval,
// with the number of entries suppressed since the last one.
type logThrottle struct {
	logger *slog.Logger
	now    func() time.Time

	mu      sync.Mutex
	entries map[logKey]*logEntry
}

type logKey struct{ rule, kind string }

type logEntry struct {
	last       time.Time
	suppressed int
}

func newLogThrottle(logger *slog.Logger) *logThrottle {
	return &logThrottle{
		logger:  logger,
		now:     time.Now,
		mu:      sync.Mutex{},
		entries: map[logKey]*logEntry{},
	}
}

// log logs msg for rule and kind unless one was logged within logInterval.
func (t *logThrottle) log(ctx context.Context, level slog.Level, rule, kind, msg string, attrs ...slog.Attr) {
	now := t.now()
	key := logKey{rule: rule, kind: kind}

	t.mu.Lock()

	entry, ok := t.entries[key]
	if ok && now.Sub(entry.last) < logInterval {
		entry.suppressed++
		t.mu.Unlock()

		return
	}

	suppressed := 0
	if ok {
		suppressed = entry.suppressed
	}

	t.entries[key] = &logEntry{last: now, suppressed: 0}
	t.mu.Unlock()

	attrs = append(attrs, slog.String("rule", rule), slog.Int("suppressed", suppressed))
	t.logger.LogAttrs(ctx, level, msg, attrs...)
}
