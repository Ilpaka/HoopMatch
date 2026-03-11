// Package service holds the match domain logic.
package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/repository"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

//go:generate mockgen -destination=mocks_test.go -package=service_test -source=match.go

// Repo abstracts the match repository.
type Repo interface {
	Create(ctx context.Context, m repository.Match) error
	GetByID(ctx context.Context, id string) (repository.Match, error)
	UpdateStatus(ctx context.Context, id string, status int32) error
	AddPlayer(ctx context.Context, matchID, userID string, team int32) error
	SaveResult(ctx context.Context, id string, scoreA, scoreB int32, submittedBy string, status int32) error
	Complete(ctx context.Context, id string) error
	ListByUser(ctx context.Context, userID string, statusFilter int32, limit int) ([]repository.Match, error)
}

// LivePublisher delivers events to the in-memory hub.
type LivePublisher interface {
	Publish(matchID string, ev *matchv1.MatchEvent)
}

// EventPublisher delivers events to Kafka.
type EventPublisher interface {
	Publish(ctx context.Context, ev matchkafka.Event) error
}

// RatingClient is the gRPC client to the rating service (used on confirm).
type RatingClient interface {
	CalculateRating(ctx context.Context, in *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error)
}

// MatchService glues everything together.
type MatchService struct {
	repo   Repo
	live   LivePublisher
	events EventPublisher
	rating RatingClient
	now    func() time.Time
}

// New constructs a MatchService. Any of live/events/rating may be nil for tests;
// callers needing real behavior must supply them.
func New(repo Repo, live LivePublisher, events EventPublisher, rating RatingClient) *MatchService {
	return &MatchService{
		repo:   repo,
		live:   live,
		events: events,
		rating: rating,
		now:    time.Now,
	}
}

func teamCapacity(f matchv1.MatchFormat) int {
	switch f {
	case matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE:
		return 1
	case matchv1.MatchFormat_MATCH_FORMAT_TWO_VS_TWO:
		return 2
	case matchv1.MatchFormat_MATCH_FORMAT_THREE_VS_THREE:
		return 3
	case matchv1.MatchFormat_MATCH_FORMAT_FIVE_VS_FIVE:
		return 5
	}
	return 0
}

// CreateMatch starts a new match with the creator in team A.
func (s *MatchService) CreateMatch(ctx context.Context, creatorID string, format matchv1.MatchFormat) (string, matchv1.MatchStatus, error) {
	if teamCapacity(format) == 0 {
		return "", 0, fmt.Errorf("%w: unknown match format", errs.ErrInvalidArg)
	}
	m := repository.Match{
		ID:        uuid.NewString(),
		CreatorID: creatorID,
		Format:    int32(format),
		Status:    int32(matchv1.MatchStatus_MATCH_STATUS_CREATED),
		TeamA:     []string{creatorID},
		TeamB:     []string{},
	}
	if err := s.repo.Create(ctx, m); err != nil {
		return "", 0, err
	}
	_ = s.events.Publish(ctx, matchkafka.Event{
		Type: matchkafka.EventMatchCreated, MatchID: m.ID, ActorUserID: creatorID,
		TeamA: m.TeamA,
	})
	return m.ID, matchv1.MatchStatus_MATCH_STATUS_CREATED, nil
}

func contains(xs []string, v string) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

// JoinMatch attaches a user to the requested team (or auto-balances).
func (s *MatchService) JoinMatch(ctx context.Context, userID, matchID string, preferred int32) (matchv1.MatchStatus, int32, error) {
	m, err := s.repo.GetByID(ctx, matchID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return 0, 0, fmt.Errorf("%w: match", errs.ErrNotFound)
		}
		return 0, 0, err
	}
	if m.Status != int32(matchv1.MatchStatus_MATCH_STATUS_CREATED) {
		return 0, 0, fmt.Errorf("%w: match not joinable", errs.ErrFailedPrecondition)
	}
	if contains(m.TeamA, userID) || contains(m.TeamB, userID) {
		return 0, 0, fmt.Errorf("%w: already in match", errs.ErrConflict)
	}
	cap := teamCapacity(matchv1.MatchFormat(m.Format))
	team := preferred
	if team != 1 && team != 2 {
		if len(m.TeamA) <= len(m.TeamB) {
			team = 1
		} else {
			team = 2
		}
	}
	currentLen := func(t int32) int {
		if t == 1 {
			return len(m.TeamA)
		}
		return len(m.TeamB)
	}
	if currentLen(team) >= cap {
		// try the other team
		other := int32(3 - team)
		if currentLen(other) >= cap {
			return 0, 0, fmt.Errorf("%w: match full", errs.ErrFailedPrecondition)
		}
		team = other
	}
	if err := s.repo.AddPlayer(ctx, matchID, userID, team); err != nil {
		return 0, 0, err
	}

	newStatus := matchv1.MatchStatus_MATCH_STATUS_CREATED
	if len(m.TeamA)+len(m.TeamB)+1 == cap*2 {
		newStatus = matchv1.MatchStatus_MATCH_STATUS_ACTIVE
		if err := s.repo.UpdateStatus(ctx, matchID, int32(newStatus)); err != nil {
			return 0, 0, err
		}
	}

	s.live.Publish(matchID, &matchv1.MatchEvent{
		MatchId: matchID, Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_PLAYER_JOINED,
		ActorUserId: userID, EmittedAtUnix: s.now().Unix(),
	})
	_ = s.events.Publish(ctx, matchkafka.Event{
		Type: matchkafka.EventPlayerJoined, MatchID: matchID, ActorUserID: userID,
	})
	if newStatus == matchv1.MatchStatus_MATCH_STATUS_ACTIVE {
		s.live.Publish(matchID, &matchv1.MatchEvent{
			MatchId: matchID, Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_MATCH_STARTED,
			EmittedAtUnix: s.now().Unix(),
		})
		_ = s.events.Publish(ctx, matchkafka.Event{
			Type: matchkafka.EventMatchStarted, MatchID: matchID,
		})
	}
	return newStatus, team, nil
}

// SubmitResult moves a match into RESULT_PENDING.
func (s *MatchService) SubmitResult(ctx context.Context, userID, matchID string, scoreA, scoreB int32) (matchv1.MatchStatus, error) {
	if scoreA < 0 || scoreB < 0 {
		return 0, fmt.Errorf("%w: scores must be non-negative", errs.ErrInvalidArg)
	}
	m, err := s.repo.GetByID(ctx, matchID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return 0, fmt.Errorf("%w: match", errs.ErrNotFound)
		}
		return 0, err
	}
	if m.Status != int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE) {
		return 0, fmt.Errorf("%w: match not active", errs.ErrFailedPrecondition)
	}
	if !contains(m.TeamA, userID) && !contains(m.TeamB, userID) {
		return 0, fmt.Errorf("%w: only participants can submit", errs.ErrPermissionDenied)
	}
	newStatus := int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING)
	if err := s.repo.SaveResult(ctx, matchID, scoreA, scoreB, userID, newStatus); err != nil {
		return 0, err
	}
	s.live.Publish(matchID, &matchv1.MatchEvent{
		MatchId: matchID, Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_RESULT_SUBMITTED,
		ActorUserId: userID, TeamAScore: scoreA, TeamBScore: scoreB, EmittedAtUnix: s.now().Unix(),
	})
	_ = s.events.Publish(ctx, matchkafka.Event{
		Type: matchkafka.EventResultSubmitted, MatchID: matchID, ActorUserID: userID,
		TeamAScore: scoreA, TeamBScore: scoreB,
	})
	return matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING, nil
}

// ConfirmResult finalises a match or returns it to ACTIVE on rejection.
func (s *MatchService) ConfirmResult(ctx context.Context, userID, matchID string, confirmed bool) (matchv1.MatchStatus, error) {
	m, err := s.repo.GetByID(ctx, matchID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return 0, fmt.Errorf("%w: match", errs.ErrNotFound)
		}
		return 0, err
	}
	if m.Status != int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING) {
		return 0, fmt.Errorf("%w: nothing to confirm", errs.ErrFailedPrecondition)
	}
	if !contains(m.TeamA, userID) && !contains(m.TeamB, userID) {
		return 0, fmt.Errorf("%w: only participants can confirm", errs.ErrPermissionDenied)
	}
	if userID == m.SubmittedByUserID {
		return 0, fmt.Errorf("%w: opponent must confirm", errs.ErrPermissionDenied)
	}

	if !confirmed {
		if err := s.repo.UpdateStatus(ctx, matchID, int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE)); err != nil {
			return 0, err
		}
		return matchv1.MatchStatus_MATCH_STATUS_ACTIVE, nil
	}

	if err := s.repo.Complete(ctx, matchID); err != nil {
		return 0, err
	}

	if s.rating != nil {
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, _ = s.rating.CalculateRating(rctx, &ratingv1.CalculateRatingRequest{
			MatchId:        matchID,
			TeamAPlayerIds: m.TeamA,
			TeamBPlayerIds: m.TeamB,
			TeamAScore:     m.TeamAScore,
			TeamBScore:     m.TeamBScore,
		})
	}

	s.live.Publish(matchID, &matchv1.MatchEvent{
		MatchId: matchID, Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_MATCH_COMPLETED,
		TeamAScore: m.TeamAScore, TeamBScore: m.TeamBScore, EmittedAtUnix: s.now().Unix(),
	})
	_ = s.events.Publish(ctx, matchkafka.Event{
		Type: matchkafka.EventMatchCompleted, MatchID: matchID,
		TeamA: m.TeamA, TeamB: m.TeamB,
		TeamAScore: m.TeamAScore, TeamBScore: m.TeamBScore,
	})
	return matchv1.MatchStatus_MATCH_STATUS_COMPLETED, nil
}

// GetMatch loads a match by id and converts it to the proto form.
func (s *MatchService) GetMatch(ctx context.Context, matchID string) (*matchv1.Match, error) {
	m, err := s.repo.GetByID(ctx, matchID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, fmt.Errorf("%w: match", errs.ErrNotFound)
		}
		return nil, err
	}
	return toProto(m), nil
}

// ListMyMatches returns matches the user participates in.
func (s *MatchService) ListMyMatches(ctx context.Context, userID string, status matchv1.MatchStatus, limit int) ([]*matchv1.Match, error) {
	rows, err := s.repo.ListByUser(ctx, userID, int32(status), limit)
	if err != nil {
		return nil, err
	}
	out := make([]*matchv1.Match, 0, len(rows))
	for _, m := range rows {
		out = append(out, toProto(m))
	}
	return out, nil
}

// PushLiveEvent allows the streaming layer to forward player events into the hub.
func (s *MatchService) PushLiveEvent(matchID string, ev *matchv1.MatchEvent) {
	s.live.Publish(matchID, ev)
}

func toProto(m repository.Match) *matchv1.Match {
	var completed int64
	if m.CompletedAt != nil {
		completed = m.CompletedAt.Unix()
	}
	return &matchv1.Match{
		Id:                m.ID,
		CreatorId:         m.CreatorID,
		Format:            matchv1.MatchFormat(m.Format),
		Status:            matchv1.MatchStatus(m.Status),
		TeamAPlayerIds:    m.TeamA,
		TeamBPlayerIds:    m.TeamB,
		TeamAScore:        m.TeamAScore,
		TeamBScore:        m.TeamBScore,
		SubmittedByUserId: m.SubmittedByUserID,
		CreatedAtUnix:     m.CreatedAt.Unix(),
		CompletedAtUnix:   completed,
	}
}
