// Package transport adapts the rating service to gRPC.
package transport

import (
	"context"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

// Server implements ratingv1.RatingServiceServer.
type Server struct {
	ratingv1.UnimplementedRatingServiceServer
	svc *service.Service
}

// NewServer constructs the gRPC handler.
func NewServer(svc *service.Service) *Server { return &Server{svc: svc} }

// CalculateRating implements RatingService/CalculateRating.
func (s *Server) CalculateRating(ctx context.Context, req *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error) {
	resp, err := s.svc.CalculateRating(ctx, req)
	if err != nil {
		return nil, errs.Map(err)
	}
	return resp, nil
}

// GetLeaderboard implements RatingService/GetLeaderboard.
func (s *Server) GetLeaderboard(ctx context.Context, req *ratingv1.GetLeaderboardRequest) (*ratingv1.GetLeaderboardResponse, error) {
	top, err := s.svc.GetLeaderboard(ctx, req.GetLimit())
	if err != nil {
		return nil, errs.Map(err)
	}
	return &ratingv1.GetLeaderboardResponse{Top: top}, nil
}

// WatchLeaderboard implements RatingService/WatchLeaderboard (server streaming).
func (s *Server) WatchLeaderboard(_ *ratingv1.WatchLeaderboardRequest, stream ratingv1.RatingService_WatchLeaderboardServer) error {
	ch, cancel := s.svc.Subscribe()
	defer cancel()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case upd, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(upd); err != nil {
				return err
			}
		}
	}
}
