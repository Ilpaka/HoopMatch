package interceptors_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

func TestUnaryRecovery_ConvertsPanic(t *testing.T) {
	t.Parallel()
	log := zap.NewNop()

	interceptor := interceptors.UnaryRecovery(log)
	_, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/x.Y/Z"},
		func(ctx context.Context, req any) (any, error) {
			panic("boom")
		},
	)
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))
}

func TestUnaryRecovery_PassesThrough(t *testing.T) {
	t.Parallel()

	interceptor := interceptors.UnaryRecovery(zap.NewNop())
	resp, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/x.Y/Z"},
		func(ctx context.Context, req any) (any, error) { return "ok", nil },
	)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp)
}

func TestStreamRecovery_ConvertsPanic(t *testing.T) {
	t.Parallel()

	interceptor := interceptors.StreamRecovery(zap.NewNop())
	err := interceptor(
		nil,
		&fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: "/x.Y/Z"},
		func(_ any, _ grpc.ServerStream) error { panic("boom") },
	)
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))
}
