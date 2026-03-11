// Package transport adapts MatchService and live streaming to gRPC.
package transport

import (
	"context"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

// MatchServer is the unary half of the match transport.
type MatchServer struct {
	matchv1.UnimplementedMatchServiceServer
	svc *service.MatchService
}

// NewMatchServer constructs the unary handler.
func NewMatchServer(svc *service.MatchService) *MatchServer { return &MatchServer{svc: svc} }

func requireUID(ctx context.Context) (string, error) {
	uid := interceptors.UserIDFromContext(ctx)
	if uid == "" {
		return "", errs.Unauthenticated("missing user")
	}
	return uid, nil
}

// CreateMatch implements MatchService/CreateMatch.
func (s *MatchServer) CreateMatch(ctx context.Context, req *matchv1.CreateMatchRequest) (*matchv1.CreateMatchResponse, error) {
	uid, err := requireUID(ctx)
	if err != nil {
		return nil, err
	}
	id, st, err := s.svc.CreateMatch(ctx, uid, req.GetFormat())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.CreateMatchResponse{MatchId: id, Status: st}, nil
}

// JoinMatch implements MatchService/JoinMatch.
func (s *MatchServer) JoinMatch(ctx context.Context, req *matchv1.JoinMatchRequest) (*matchv1.JoinMatchResponse, error) {
	uid, err := requireUID(ctx)
	if err != nil {
		return nil, err
	}
	st, team, err := s.svc.JoinMatch(ctx, uid, req.GetMatchId(), req.GetPreferredTeam())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.JoinMatchResponse{Status: st, JoinedTeam: team}, nil
}

// SubmitResult implements MatchService/SubmitResult.
func (s *MatchServer) SubmitResult(ctx context.Context, req *matchv1.SubmitResultRequest) (*matchv1.SubmitResultResponse, error) {
	uid, err := requireUID(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.svc.SubmitResult(ctx, uid, req.GetMatchId(), req.GetTeamAScore(), req.GetTeamBScore())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.SubmitResultResponse{Status: st}, nil
}

// ConfirmResult implements MatchService/ConfirmResult.
func (s *MatchServer) ConfirmResult(ctx context.Context, req *matchv1.ConfirmResultRequest) (*matchv1.ConfirmResultResponse, error) {
	uid, err := requireUID(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.svc.ConfirmResult(ctx, uid, req.GetMatchId(), req.GetConfirmed())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.ConfirmResultResponse{Status: st}, nil
}

// GetMatch implements MatchService/GetMatch.
func (s *MatchServer) GetMatch(ctx context.Context, req *matchv1.GetMatchRequest) (*matchv1.GetMatchResponse, error) {
	m, err := s.svc.GetMatch(ctx, req.GetMatchId())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.GetMatchResponse{Match: m}, nil
}

// ListMyMatches implements MatchService/ListMyMatches.
func (s *MatchServer) ListMyMatches(ctx context.Context, req *matchv1.ListMyMatchesRequest) (*matchv1.ListMyMatchesResponse, error) {
	uid, err := requireUID(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.svc.ListMyMatches(ctx, uid, req.GetStatusFilter(), int(req.GetLimit()))
	if err != nil {
		return nil, errs.Map(err)
	}
	return &matchv1.ListMyMatchesResponse{Matches: out}, nil
}
