package ratelimit_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/eidon-go/core/contrib/ratelimit"
)

func TestLimitValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit ratelimit.Limit
		want  []string
	}{
		{name: "per minute", limit: ratelimit.PerMinute(5)},
		{name: "with burst", limit: ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100}},
		{name: "zero value", limit: ratelimit.Limit{}, want: []string{"rate 0", "period 0s"}},
		{
			name:  "negative burst",
			limit: ratelimit.Limit{Rate: 1, Period: time.Second, Burst: -1},
			want:  []string{"burst -1"},
		},
		{name: "one per microsecond", limit: ratelimit.PerSecond(1_000_000)},
		{name: "a yearly limit", limit: ratelimit.Limit{Rate: 12, Period: 365 * 24 * time.Hour, Burst: 12}},
		{
			name:  "a burst held longer than MaxSpan",
			limit: ratelimit.Limit{Rate: 1, Period: time.Hour, Burst: 3_000_000_000},
			want:  []string{"holds a subject longer than"},
		},
		{
			name:  "a period longer than MaxSpan",
			limit: ratelimit.Limit{Rate: 1, Period: 1<<63 - 1, Burst: 1},
			want:  []string{"holds a subject longer than"},
		},
		{
			name:  "interval below a microsecond",
			limit: ratelimit.PerSecond(1_000_001),
			want:  []string{"more than one per 1µs"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.limit.Validate()
			if len(tt.want) == 0 {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, ratelimit.ErrInvalidLimit)

			for _, want := range tt.want {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestLimitEffectiveBurst(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 5, ratelimit.PerMinute(5).EffectiveBurst())
	assert.Equal(t, 100, ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100}.EffectiveBurst())
}

func TestInvalidCallIsNotCounted(t *testing.T) {
	t.Parallel()

	const email = "a@example.com"

	limit := ratelimit.PerMinute(5)

	tests := []struct {
		name string
		call func(context.Context, ratelimit.Limiter) error
		want error
	}{
		{
			name: "n zero",
			call: func(ctx context.Context, l ratelimit.Limiter) error {
				_, err := l.AllowN(ctx, "login", email, limit, 0)

				return err
			},
			want: ratelimit.ErrInvalidLimit,
		},
		{
			name: "n above the burst",
			call: func(ctx context.Context, l ratelimit.Limiter) error {
				_, err := l.AllowN(ctx, "login", email, limit, 6)

				return err
			},
			want: ratelimit.ErrInvalidLimit,
		},
		{
			name: "invalid limit",
			call: func(ctx context.Context, l ratelimit.Limiter) error {
				_, err := l.Allow(ctx, "login", email, ratelimit.Limit{})

				return err
			},
			want: ratelimit.ErrInvalidLimit,
		},
		{
			name: "empty subject",
			call: func(ctx context.Context, l ratelimit.Limiter) error {
				_, err := l.Allow(ctx, "login", "", limit)

				return err
			},
			want: ratelimit.ErrInvalidKey,
		},
		{
			name: "peek with empty rule",
			call: func(ctx context.Context, l ratelimit.Limiter) error {
				_, err := l.Peek(ctx, "", email, limit)

				return err
			},
			want: ratelimit.ErrInvalidKey,
		},
		{
			name: "reset with empty subject",
			call: func(ctx context.Context, l ratelimit.Limiter) error { return l.Reset(ctx, "login", "") },
			want: ratelimit.ErrInvalidKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, tt.call(t.Context(), ratelimit.NewMemory()), tt.want)
		})
	}
}
