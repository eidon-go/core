package redis

import (
	"crypto/tls"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
)

func TestUniversalOptions(t *testing.T) {
	t.Parallel()

	t.Run("defaults", func(t *testing.T) {
		t.Parallel()

		o := newOptions(nil)
		u := o.universalOptions(Config{Addrs: []string{"a:6379"}})

		assert.Equal(t, []string{"a:6379"}, u.Addrs)
		assert.Equal(t, DefaultConnMaxLifetime, u.ConnMaxLifetime)
		assert.Equal(t, DefaultConnMaxLifetimeReapInterval, u.ConnMaxLifetimeReapInterval)
		assert.Equal(t, DefaultConnMaxLifetimeJitter, u.ConnMaxLifetimeJitter)
		assert.Zero(t, u.ReadTimeout)
		assert.Zero(t, u.MaxRetries)
		assert.Nil(t, u.TLSConfig)
	})

	t.Run("every field", func(t *testing.T) {
		t.Parallel()

		cfg := Config{
			Addrs: []string{"a:26379"}, MasterName: "m", Username: "u", Password: "p",
			SentinelUsername: "su", SentinelPassword: "sp", DB: 2, TLS: true, PoolSize: 7, MinIdleConns: 1,
			DialTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second,
			PoolTimeout: 4 * time.Second, ConnMaxIdleTime: 5 * time.Second, ConnMaxLifetime: 6 * time.Second,
			MaxRetries: 8, MinRetryBackoff: time.Millisecond, MaxRetryBackoff: 9 * time.Millisecond,
			ConnMaxLifetimeJitter: 10 * time.Second, ConnMaxLifetimeReapInterval: 11 * time.Second,
		}

		o := newOptions(nil)
		u := o.universalOptions(cfg)

		assert.Equal(t, &goredis.UniversalOptions{
			Addrs: []string{"a:26379"}, MasterName: "m", Username: "u", Password: "p",
			SentinelUsername: "su", SentinelPassword: "sp", DB: 2, PoolSize: 7, MinIdleConns: 1,
			TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
			DialTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second,
			PoolTimeout: 4 * time.Second, ConnMaxIdleTime: 5 * time.Second, ConnMaxLifetime: 6 * time.Second,
			MaxRetries: 8, MinRetryBackoff: time.Millisecond, MaxRetryBackoff: 9 * time.Millisecond,
			ConnMaxLifetimeJitter: 10 * time.Second, ConnMaxLifetimeReapInterval: 11 * time.Second,
			ContextTimeoutEnabled: true,
		}, u)

		cfg.Addrs[0] = "changed"
		assert.Equal(t, "a:26379", u.Addrs[0], "Addrs are copied")
	})

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()

		o := newOptions(nil)
		u := o.universalOptions(Config{
			Addrs: []string{"a:6379"}, Cluster: true, ReadTimeout: -time.Second, WriteTimeout: -1,
			ConnMaxIdleTime: -1, ConnMaxLifetime: -1, MaxRetries: -5,
		})

		assert.True(t, u.IsClusterMode)
		assert.Equal(t, time.Duration(-1), u.ReadTimeout)
		assert.Equal(t, time.Duration(-1), u.WriteTimeout)
		assert.Equal(t, time.Duration(-1), u.ConnMaxIdleTime)
		assert.Zero(t, u.ConnMaxLifetime, "go-redis: never")
		assert.Zero(t, u.ConnMaxLifetimeJitter, "nothing expires: no jitter")
		assert.Zero(t, u.ConnMaxLifetimeReapInterval, "nothing expires: no reaper")
		assert.Equal(t, -1, u.MaxRetries)
	})

	t.Run("options", func(t *testing.T) {
		t.Parallel()

		custom := &tls.Config{ServerName: "redis.internal", MinVersion: tls.VersionTLS13}
		o := newOptions([]Option{
			WithTLSConfig(custom),
			WithUniversalOptions(nil),
			WithUniversalOptions(func(u *goredis.UniversalOptions) { u.Protocol = 2 }),
			WithUniversalOptions(func(u *goredis.UniversalOptions) {
				u.ClientName = "svc"
				u.ContextTimeoutEnabled = false
			}),
		})
		u := o.universalOptions(Config{Addrs: []string{"a:6379"}})

		assert.False(t, u.ContextTimeoutEnabled, "WithUniversalOptions overrides it")
		assert.Equal(t, "redis.internal", u.TLSConfig.ServerName)
		assert.NotSame(t, custom, u.TLSConfig, "cloned")
		assert.Equal(t, 2, u.Protocol)
		assert.Equal(t, "svc", u.ClientName)
	})
}

func TestUniversalOptions_Jitter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want time.Duration
	}{
		{name: "default", want: DefaultConnMaxLifetimeJitter},
		{
			name: "a tenth of a custom lifetime",
			cfg:  Config{ConnMaxLifetime: 10 * time.Minute},
			want: time.Minute,
		},
		{
			name: "explicit",
			cfg:  Config{ConnMaxLifetimeJitter: 5 * time.Second},
			want: 5 * time.Second,
		},
		{
			name: "explicit with a custom lifetime",
			cfg:  Config{ConnMaxLifetime: 10 * time.Minute, ConnMaxLifetimeJitter: 5 * time.Second},
			want: 5 * time.Second,
		},
		{name: "negative disables", cfg: Config{ConnMaxLifetimeJitter: -1}},
		{name: "none without a lifetime", cfg: Config{ConnMaxLifetime: -1}},
		{
			name: "none without a lifetime even when set",
			cfg:  Config{ConnMaxLifetime: -1, ConnMaxLifetimeJitter: time.Minute},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cfg.Addrs = []string{"a:6379"}

			o := newOptions(nil)
			u := o.universalOptions(tt.cfg)

			assert.Equal(t, tt.want, u.ConnMaxLifetimeJitter)
		})
	}
}

func TestUniversalOptions_Reaper(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want time.Duration
	}{
		{name: "default", want: DefaultConnMaxLifetimeReapInterval},
		{
			name: "explicit",
			cfg:  Config{ConnMaxLifetimeReapInterval: 10 * time.Second},
			want: 10 * time.Second,
		},
		{name: "negative disables", cfg: Config{ConnMaxLifetimeReapInterval: -1}},
		{
			name: "default with only the lifetime",
			cfg:  Config{ConnMaxIdleTime: -1},
			want: DefaultConnMaxLifetimeReapInterval,
		},
		{
			name: "default with only the idle time",
			cfg:  Config{ConnMaxLifetime: -1},
			want: DefaultConnMaxLifetimeReapInterval,
		},
		{name: "off when nothing expires", cfg: Config{ConnMaxLifetime: -1, ConnMaxIdleTime: -1}},
		{
			name: "explicit when nothing expires",
			cfg:  Config{ConnMaxLifetime: -1, ConnMaxIdleTime: -1, ConnMaxLifetimeReapInterval: time.Second},
			want: time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cfg.Addrs = []string{"a:6379"}

			o := newOptions(nil)
			u := o.universalOptions(tt.cfg)

			assert.Equal(t, tt.want, u.ConnMaxLifetimeReapInterval)
		})
	}

	t.Run("WithUniversalOptions overrides it", func(t *testing.T) {
		t.Parallel()

		o := newOptions([]Option{WithUniversalOptions(func(u *goredis.UniversalOptions) {
			u.ConnMaxLifetimeReapInterval = 0
		})})
		u := o.universalOptions(Config{Addrs: []string{"a:6379"}})

		assert.Zero(t, u.ConnMaxLifetimeReapInterval)
	})
}
