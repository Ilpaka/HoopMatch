// Package interceptors holds shared gRPC server interceptors.
package interceptors

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/mdkeys"
)

// TokenValidator validates an opaque access token and returns the subject (user id).
type TokenValidator interface {
	ValidateToken(ctx context.Context, token string) (userID string, err error)
}

// PublicMethods are paths that bypass auth: registration, login, reflection, health.
var PublicMethods = map[string]struct{}{
	"/auth.v1.AuthService/Register":                                  {},
	"/auth.v1.AuthService/Login":                                     {},
	"/auth.v1.AuthService/ValidateToken":                             {},
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo":      {},
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo": {},
	"/grpc.health.v1.Health/Check":                                   {},
	"/grpc.health.v1.Health/Watch":                                   {},
}

// UnaryAuth returns a unary server interceptor that enforces JWT in metadata
// and attaches the user id to the request context.
func UnaryAuth(v TokenValidator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if _, public := PublicMethods[info.FullMethod]; public {
			return handler(ctx, req)
		}
		newCtx, err := authenticate(ctx, v)
		if err != nil {
			return nil, err
		}
		return handler(newCtx, req)
	}
}

// StreamAuth is the streaming counterpart of UnaryAuth.
func StreamAuth(v TokenValidator) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if _, public := PublicMethods[info.FullMethod]; public {
			return handler(srv, ss)
		}
		newCtx, err := authenticate(ss.Context(), v)
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: newCtx})
	}
}

func authenticate(ctx context.Context, v TokenValidator) (context.Context, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing metadata")
	}
	vals := md.Get(mdkeys.Authorization)
	if len(vals) == 0 {
		return nil, status.Error(codes.Unauthenticated, "missing authorization header")
	}
	token := strings.TrimPrefix(vals[0], "Bearer ")
	if token == vals[0] {
		return nil, status.Error(codes.Unauthenticated, "authorization must use Bearer scheme")
	}
	uid, err := v.ValidateToken(ctx, token)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "invalid token")
	}
	return context.WithValue(ctx, mdkeys.UserIDKey, uid), nil
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// UserIDFromContext returns the user id placed by the auth interceptor, or "".
func UserIDFromContext(ctx context.Context) string {
	v := ctx.Value(mdkeys.UserIDKey)
	if v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

// WithUserID is a test helper that attaches a user id to a context.
func WithUserID(ctx context.Context, uid string) context.Context {
	return context.WithValue(ctx, mdkeys.UserIDKey, uid)
}
