package redis_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	rlredis "github.com/eidon-go/core/contrib/ratelimit/redis"
)

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prefix  string
		wantErr bool
	}{
		{name: "service and environment", prefix: "prod:billing"},
		{name: "required", prefix: "", wantErr: true},
		{name: "trailing colon", prefix: "prod:", wantErr: true},
		{name: "hash tag", prefix: "{prod}", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := rlredis.Config{Prefix: tt.prefix, Timeout: 0}.Validate()
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, rlredis.ErrInvalidConfig)
		})
	}
}

func TestNewRejectsNilClient(t *testing.T) {
	t.Parallel()

	_, err := rlredis.New(nil, rlredis.Config{Prefix: "test", Timeout: 0})
	require.ErrorIs(t, err, rlredis.ErrInvalidConfig)
}
