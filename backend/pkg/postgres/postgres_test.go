package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/postgres"
)

func TestNew_RejectsEmptyURL(t *testing.T) {
	t.Parallel()
	_, err := postgres.New(context.Background(), postgres.Config{})
	require.Error(t, err)
}

func TestNew_FailsOnUnreachableServer(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := postgres.New(ctx, postgres.Config{
		URL:            "postgres://x:x@127.0.0.1:1/none?sslmode=disable",
		ConnectTimeout: 500 * time.Millisecond,
	})
	require.Error(t, err)
}
