package interceptors_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

type fakeValidator struct {
	uid string
	err error
}

func (f fakeValidator) ValidateToken(_ context.Context, token string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	if token == "" {
		return "", errors.New("empty")
	}
	return f.uid, nil
}

func TestUnaryAuth_AllowsPublicMethods(t *testing.T) {
	t.Parallel()

	interceptor := interceptors.UnaryAuth(fakeValidator{err: errors.New("never called")})
	resp, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/auth.v1.AuthService/Login"},
		func(ctx context.Context, req any) (any, error) { return "ok", nil },
	)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp)
}

func TestUnaryAuth_RejectsMissingMetadata(t *testing.T) {
	t.Parallel()

	interceptor := interceptors.UnaryAuth(fakeValidator{uid: "u1"})
	_, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/match.v1.MatchService/CreateMatch"},
		func(ctx context.Context, req any) (any, error) { return "ok", nil },
	)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestUnaryAuth_RejectsMissingBearer(t *testing.T) {
	t.Parallel()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "plain-token"))
	interceptor := interceptors.UnaryAuth(fakeValidator{uid: "u1"})
	_, err := interceptor(
		ctx, "req",
		&grpc.UnaryServerInfo{FullMethod: "/match.v1.MatchService/CreateMatch"},
		func(ctx context.Context, req any) (any, error) { return "ok", nil },
	)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestUnaryAuth_RejectsInvalidToken(t *testing.T) {
	t.Parallel()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer xyz"))
	interceptor := interceptors.UnaryAuth(fakeValidator{err: errors.New("nope")})
	_, err := interceptor(
		ctx, "req",
		&grpc.UnaryServerInfo{FullMethod: "/match.v1.MatchService/CreateMatch"},
		func(ctx context.Context, req any) (any, error) { return "ok", nil },
	)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestUnaryAuth_AttachesUserID(t *testing.T) {
	t.Parallel()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer t"))
	interceptor := interceptors.UnaryAuth(fakeValidator{uid: "user-7"})

	var seenUID string
	_, err := interceptor(
		ctx, "req",
		&grpc.UnaryServerInfo{FullMethod: "/match.v1.MatchService/CreateMatch"},
		func(ctx context.Context, req any) (any, error) {
			seenUID = interceptors.UserIDFromContext(ctx)
			return "ok", nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, "user-7", seenUID)
}

func TestUserIDFromContext_Empty(t *testing.T) {
	t.Parallel()
	assert.Empty(t, interceptors.UserIDFromContext(context.Background()))
}

func TestWithUserID_RoundTrip(t *testing.T) {
	t.Parallel()
	ctx := interceptors.WithUserID(context.Background(), "abc")
	assert.Equal(t, "abc", interceptors.UserIDFromContext(ctx))
}

type fakeStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *fakeStream) Context() context.Context { return s.ctx }

func TestStreamAuth_AttachesUserID(t *testing.T) {
	t.Parallel()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer t"))
	interceptor := interceptors.StreamAuth(fakeValidator{uid: "user-9"})

	var seenUID string
	err := interceptor(
		nil,
		&fakeStream{ctx: ctx},
		&grpc.StreamServerInfo{FullMethod: "/match.v1.MatchLiveService/WatchMatch"},
		func(_ any, ss grpc.ServerStream) error {
			seenUID = interceptors.UserIDFromContext(ss.Context())
			return nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, "user-9", seenUID)
}

func TestStreamAuth_RejectsMissing(t *testing.T) {
	t.Parallel()

	interceptor := interceptors.StreamAuth(fakeValidator{uid: "u"})
	err := interceptor(
		nil,
		&fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: "/match.v1.MatchLiveService/WatchMatch"},
		func(_ any, _ grpc.ServerStream) error { return nil },
	)
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}
