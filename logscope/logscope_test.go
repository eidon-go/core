package logscope_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/logscope"
)

// newLogger writes text lines without the time, so they can be compared.
func newLogger(out *bytes.Buffer) *slog.Logger {
	return slog.New(logscope.Handler(slog.NewTextHandler(out, &slog.HandlerOptions{
		AddSource: false,
		Level:     slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.Attr{}
			}

			return a
		},
	})))
}

func TestHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		log  func(ctx context.Context, logger *slog.Logger)
		want string
	}{
		{
			name: "an inner layer adds to the line the outer layer logs after the call",
			log: func(ctx context.Context, logger *slog.Logger) {
				ctx = logscope.New(ctx)

				inner := func(ctx context.Context) {
					ctx, cancel := context.WithCancel(ctx) // a derived context, as the next layer gets
					defer cancel()

					logscope.Add(ctx, slog.String("user.id", "u-1"))
				}
				inner(ctx)

				logger.InfoContext(ctx, "request done", slog.Int("status", 200))
			},
			want: `level=INFO msg="request done" status=200 user.id=u-1`,
		},
		{
			name: "no scope: Add does nothing, the record passes through",
			log: func(ctx context.Context, logger *slog.Logger) {
				logscope.Add(ctx, slog.String("user.id", "u-1"))
				logger.InfoContext(ctx, "background")
			},
			want: `level=INFO msg=background`,
		},
		{
			name: "no context: the record passes through",
			log: func(ctx context.Context, logger *slog.Logger) {
				ctx = logscope.New(ctx)
				logscope.Add(ctx, slog.String("user.id", "u-1"))
				logger.Info("no context")
			},
			want: `level=INFO msg="no context"`,
		},
		{
			name: "the same key replaces the earlier value, the order of first adds is kept",
			log: func(ctx context.Context, logger *slog.Logger) {
				ctx = logscope.New(ctx)
				logscope.Add(ctx, slog.String("user.id", "u-1"), slog.String("route", "/a"))
				logscope.Add(ctx, slog.String("user.id", "u-2"))
				logger.InfoContext(ctx, "line")
			},
			want: `level=INFO msg=line user.id=u-2 route=/a`,
		},
		{
			name: "New on a context with a scope shares it",
			log: func(ctx context.Context, logger *slog.Logger) {
				outer := logscope.New(ctx)
				inner := logscope.New(outer)
				logscope.Add(inner, slog.String("user.id", "u-1"))
				logger.InfoContext(outer, "outer line")
			},
			want: `level=INFO msg="outer line" user.id=u-1`,
		},
		{
			name: "scopes of two requests do not leak into each other",
			log: func(ctx context.Context, logger *slog.Logger) {
				first := logscope.New(ctx)
				second := logscope.New(ctx)

				logscope.Add(first, slog.String("user.id", "u-1"))
				logger.InfoContext(second, "other request")
			},
			want: `level=INFO msg="other request"`,
		},
		{
			name: "With keeps the scope, WithGroup puts it in the group",
			log: func(ctx context.Context, logger *slog.Logger) {
				ctx = logscope.New(ctx)
				logscope.Add(ctx, slog.String("user.id", "u-1"))
				logger.With("component", "auth").WithGroup("g").InfoContext(ctx, "line")
			},
			want: `level=INFO msg=line component=auth g.user.id=u-1`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			tt.log(t.Context(), newLogger(&out))

			assert.Equal(t, tt.want, strings.TrimSpace(out.String()))
		})
	}
}

func TestHandler_Enabled(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	h := logscope.Handler(slog.NewTextHandler(&out, &slog.HandlerOptions{
		AddSource:   false,
		Level:       slog.LevelWarn,
		ReplaceAttr: nil,
	}))

	assert.False(t, h.Enabled(t.Context(), slog.LevelInfo))
	assert.True(t, h.Enabled(t.Context(), slog.LevelError))
}

// TestHandler_RecordNotModified checks that a record passed on by a fan-out
// handler to another handler does not get the scope twice.
func TestHandler_RecordNotModified(t *testing.T) {
	t.Parallel()

	var first, second bytes.Buffer

	ctx := logscope.New(t.Context())
	logscope.Add(ctx, slog.String("user.id", "u-1"))

	logger := slog.New(fanout{
		logscope.Handler(slog.NewTextHandler(&first, nil)),
		slog.NewTextHandler(&second, nil),
	})
	logger.InfoContext(ctx, "line")

	assert.Contains(t, first.String(), "user.id=u-1")
	assert.NotContains(t, second.String(), "user.id")
}

// fanout passes the same record to every handler (slog.NewMultiHandler needs Go 1.26).
type fanout []slog.Handler

func (f fanout) Enabled(context.Context, slog.Level) bool { return true }

func (f fanout) Handle(ctx context.Context, record slog.Record) error {
	for _, h := range f {
		if err := h.Handle(ctx, record); err != nil {
			return err
		}
	}

	return nil
}

func (f fanout) WithAttrs([]slog.Attr) slog.Handler { return f }

func (f fanout) WithGroup(string) slog.Handler { return f }

func TestAttrs(t *testing.T) {
	t.Parallel()

	assert.Nil(t, logscope.Attrs(t.Context()), "no scope")

	ctx := logscope.New(t.Context())
	assert.Empty(t, logscope.Attrs(ctx), "empty scope")

	logscope.Add(ctx, slog.String("user.id", "u-1"))

	got := logscope.Attrs(ctx)
	require.Len(t, got, 1)

	got[0] = slog.String("user.id", "changed")
	assert.Equal(t, "u-1", logscope.Attrs(ctx)[0].Value.String(), "Attrs returns a copy")
}

func TestAdd_Concurrent(t *testing.T) {
	t.Parallel()

	ctx := logscope.New(t.Context())

	var out bytes.Buffer

	logger := newLogger(&out)

	var adders sync.WaitGroup

	for i := range 16 {
		adders.Go(func() {
			logscope.Add(ctx, slog.Int("k"+string(rune('a'+i)), i))
			_ = logscope.Attrs(ctx)
		})
	}

	adders.Wait()

	logger.InfoContext(ctx, "line")

	assert.Len(t, logscope.Attrs(ctx), 16)
}
