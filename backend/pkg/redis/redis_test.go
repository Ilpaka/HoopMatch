package redis_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/redis"
)

func TestNew_RejectsEmptyAddr(t *testing.T) {
	t.Parallel()
	_, err := redis.New(context.Background(), "", "", 0)
	require.Error(t, err)
}

func TestNew_FailsOnUnreachable(t *testing.T) {
	t.Parallel()
	_, err := redis.New(context.Background(), "127.0.0.1:1", "", 0)
	require.Error(t, err)
}
