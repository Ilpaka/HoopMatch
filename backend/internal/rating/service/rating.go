// Package service contains the rating business logic.
package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/elo"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/repository"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

//go:generate mockgen -destination=mocks_test.go -package=service_test -source=rating.go

// Repo abstracts the rating repository.
type Repo interface {
	GetOrInit(ctx context.Context, userID string) (repository.PlayerRating, error)
	UpdateAndLogTx(ctx context.Context, tx pgx.Tx, matchID, userID string, oldRating, newRating int, won bool) error
	TopN(ctx context.Context, n int) ([]repository.PlayerRating, error)
	MarkProcessed(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error)
}

// TxRunner runs fn inside a database transaction.
type TxRunner interface {
	WithTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error
}

// PoolTxRunner adapts pgxpool.Pool to TxRunner.
type PoolTxRunner struct {
	Pool pkgkafka.PgPool
}

// WithTx runs fn inside a transaction.
func (p PoolTxRunner) WithTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	tx, err := p.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Service is the rating business logic.
type Service struct {
	repo  Repo
	runTx TxRunner
	now   func() time.Time

	mu          sync.RWMutex
	subscribers []chan *ratingv1.LeaderboardUpdate
	bufferSize  int
}

// New constructs a Service.
func New(repo Repo, runTx TxRunner) *Service {
	return &Service{repo: repo, runTx: runTx, now: time.Now, bufferSize: 16}
}

// CalculateRating applies ELO to the match result and writes both team updates atomically.
func (s *Service) CalculateRating(ctx context.Context, in *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error) {
	if in.GetMatchId() == "" {
		return nil, fmt.Errorf("%w: match_id required", errs.ErrInvalidArg)
	}
	if len(in.GetTeamAPlayerIds()) == 0 || len(in.GetTeamBPlayerIds()) == 0 {
		return nil, fmt.Errorf("%w: teams must be non-empty", errs.ErrInvalidArg)
	}

	teamA := make([]repository.PlayerRating, 0, len(in.GetTeamAPlayerIds()))
	teamB := make([]repository.PlayerRating, 0, len(in.GetTeamBPlayerIds()))
	for _, uid := range in.GetTeamAPlayerIds() {
		r, err := s.repo.GetOrInit(ctx, uid)
		if err != nil {
			return nil, err
		}
		teamA = append(teamA, r)
	}
	for _, uid := range in.GetTeamBPlayerIds() {
		r, err := s.repo.GetOrInit(ctx, uid)
		if err != nil {
			return nil, err
		}
		teamB = append(teamB, r)
	}

	avgA := teamAvg(teamA)
	avgB := teamAvg(teamB)
	resA, resB := elo.MatchResult(in.GetTeamAScore(), in.GetTeamBScore())

	changes := make([]*ratingv1.RatingChange, 0, len(teamA)+len(teamB))

	err := s.runTx.WithTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		for _, p := range teamA {
			newR := elo.Update(p.Rating, avgB, resA)
			if err := s.repo.UpdateAndLogTx(ctx, tx, in.GetMatchId(), p.UserID, p.Rating, newR, resA == 1.0); err != nil {
				return err
			}
			changes = append(changes, &ratingv1.RatingChange{
				UserId: p.UserID, OldRating: int32(p.Rating), NewRating: int32(newR), Delta: int32(newR - p.Rating),
			})
		}
		for _, p := range teamB {
			newR := elo.Update(p.Rating, avgA, resB)
			if err := s.repo.UpdateAndLogTx(ctx, tx, in.GetMatchId(), p.UserID, p.Rating, newR, resB == 1.0); err != nil {
				return err
			}
			changes = append(changes, &ratingv1.RatingChange{
				UserId: p.UserID, OldRating: int32(p.Rating), NewRating: int32(newR), Delta: int32(newR - p.Rating),
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.notifyLeaderboard(ctx)
	return &ratingv1.CalculateRatingResponse{Changes: changes}, nil
}

// GetLeaderboard returns the top N players.
func (s *Service) GetLeaderboard(ctx context.Context, limit int32) ([]*ratingv1.PlayerRating, error) {
	rows, err := s.repo.TopN(ctx, int(limit))
	if err != nil {
		return nil, err
	}
	out := make([]*ratingv1.PlayerRating, 0, len(rows))
	for _, p := range rows {
		out = append(out, &ratingv1.PlayerRating{
			UserId: p.UserID, Rating: int32(p.Rating), GamesPlayed: int32(p.GamesPlayed),
			Wins: int32(p.Wins), Losses: int32(p.Losses),
		})
	}
	return out, nil
}

// Subscribe returns a channel that receives leaderboard updates plus a cancel function.
func (s *Service) Subscribe() (<-chan *ratingv1.LeaderboardUpdate, func()) {
	ch := make(chan *ratingv1.LeaderboardUpdate, s.bufferSize)
	s.mu.Lock()
	s.subscribers = append(s.subscribers, ch)
	s.mu.Unlock()
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.mu.Lock()
			for i, c := range s.subscribers {
				if c == ch {
					s.subscribers = append(s.subscribers[:i], s.subscribers[i+1:]...)
					break
				}
			}
			s.mu.Unlock()
			close(ch)
		})
	}
	return ch, cancel
}

// notifyLeaderboard pushes a fresh snapshot to every subscriber.
func (s *Service) notifyLeaderboard(ctx context.Context) {
	rows, err := s.repo.TopN(ctx, 10)
	if err != nil {
		return
	}
	upd := &ratingv1.LeaderboardUpdate{EmittedAtUnix: s.now().Unix()}
	for _, p := range rows {
		upd.Top = append(upd.Top, &ratingv1.PlayerRating{
			UserId: p.UserID, Rating: int32(p.Rating), GamesPlayed: int32(p.GamesPlayed),
			Wins: int32(p.Wins), Losses: int32(p.Losses),
		})
	}
	s.mu.RLock()
	subs := make([]chan *ratingv1.LeaderboardUpdate, len(s.subscribers))
	copy(subs, s.subscribers)
	s.mu.RUnlock()
	for _, ch := range subs {
		select {
		case ch <- upd:
		default:
			// slow subscriber — drop
		}
	}
}

func teamAvg(rs []repository.PlayerRating) int {
	if len(rs) == 0 {
		return elo.DefaultRating
	}
	sum := 0
	for _, r := range rs {
		sum += r.Rating
	}
	return sum / len(rs)
}

// ErrEmptyMatch is returned by CalculateRating when either team is empty.
var ErrEmptyMatch = errors.New("empty match teams")
