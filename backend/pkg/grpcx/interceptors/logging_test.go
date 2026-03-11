package interceptors_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

func TestUnaryLogging_LogsCodeAndMethod(t *testing.T) {
	t.Parallel()

	core, recorded := observer.New(zap.InfoLevel)
	log := zap.New(core)

	_, err := interceptors.UnaryLogging(log)(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/svc/Method"},
		func(ctx context.Context, req any) (any, error) {
			return nil, status.Error(codes.InvalidArgument, "bad")
		},
	)
	require.Error(t, err)

	entries := recorded.All()
	require.Len(t, entries, 1)
	assert.Equal(t, "rpc", entries[0].Message)
	assert.Equal(t, "/svc/Method", entries[0].ContextMap()["method"])
	assert.Equal(t, codes.InvalidArgument.String(), entries[0].ContextMap()["code"])
}

func TestStreamLogging_LogsLifecycle(t *testing.T) {
	t.Parallel()

	core, recorded := observer.New(zap.InfoLevel)
	log := zap.New(core)

	err := interceptors.StreamLogging(log)(
		nil,
		&fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: "/svc/Stream", IsServerStream: true},
		func(_ any, _ grpc.ServerStream) error { return errors.New("x") },
	)
	require.Error(t, err)
	require.Len(t, recorded.All(), 1)
	assert.Equal(t, "stream", recorded.All()[0].Message)
}
