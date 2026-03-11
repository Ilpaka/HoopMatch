// Package transport adapts the auth service to gRPC.
package transport

import (
	"context"

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

// Server implements authv1.AuthServiceServer.
type Server struct {
	authv1.UnimplementedAuthServiceServer
	svc *service.AuthService
}

// NewServer constructs the gRPC handler.
func NewServer(svc *service.AuthService) *Server { return &Server{svc: svc} }

// Register handles unary AuthService/Register.
func (s *Server) Register(ctx context.Context, req *authv1.RegisterRequest) (*authv1.RegisterResponse, error) {
	res, err := s.svc.Register(ctx, service.RegisterInput{
		Email:       req.GetEmail(),
		Password:    req.GetPassword(),
		DisplayName: req.GetDisplayName(),
	})
	if err != nil {
		return nil, errs.Map(err)
	}
	return &authv1.RegisterResponse{
		UserId:        res.UserID,
		AccessToken:   res.AccessToken,
		ExpiresAtUnix: res.ExpiresAtUnix,
	}, nil
}

// Login handles unary AuthService/Login.
func (s *Server) Login(ctx context.Context, req *authv1.LoginRequest) (*authv1.LoginResponse, error) {
	res, err := s.svc.Login(ctx, req.GetEmail(), req.GetPassword())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &authv1.LoginResponse{
		UserId:        res.UserID,
		AccessToken:   res.AccessToken,
		ExpiresAtUnix: res.ExpiresAtUnix,
	}, nil
}

// ValidateToken handles unary AuthService/ValidateToken.
func (s *Server) ValidateToken(ctx context.Context, req *authv1.ValidateTokenRequest) (*authv1.ValidateTokenResponse, error) {
	uid, exp, ok := s.svc.ValidateToken(ctx, req.GetAccessToken())
	return &authv1.ValidateTokenResponse{Valid: ok, UserId: uid, ExpiresAtUnix: exp}, nil
}
