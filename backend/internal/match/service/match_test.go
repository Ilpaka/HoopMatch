package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

func build(t *testing.T) (*service.MatchService, *MockRepo, *MockLivePublisher, *MockEventPublisher, *MockRatingClient) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMockRepo(ctrl)
	live := NewMockLivePublisher(ctrl)
	ev := NewMockEventPublisher(ctrl)
	rc := NewMockRatingClient(ctrl)
	return service.New(repo, live, ev, rc), repo, live, ev, rc
}

func TestCreateMatch_HappyPath(t *testing.T) {
	t.Parallel()
	svc, repo, _, ev, _ := build(t)

	repo.EXPECT().Create(gomock.Any(), gomock.AssignableToTypeOf(repository.Match{})).
		DoAndReturn(func(_ context.Context, m repository.Match) error {
			assert.Equal(t, []string{"u1"}, m.TeamA)
			assert.Equal(t, int32(matchv1.MatchStatus_MATCH_STATUS_CREATED), m.Status)
			return nil
		})
	ev.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)

	id, st, err := svc.CreateMatch(context.Background(), "u1", matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE)
	require.NoError(t, err)
	assert.NotEmpty(t, id)
	assert.Equal(t, matchv1.MatchStatus_MATCH_STATUS_CREATED, st)
}

func TestCreateMatch_InvalidFormat(t *testing.T) {
	t.Parallel()
	svc, _, _, _, _ := build(t)
	_, _, err := svc.CreateMatch(context.Background(), "u", matchv1.MatchFormat_MATCH_FORMAT_UNSPECIFIED)
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestJoinMatch_AutoFillStartsMatch(t *testing.T) {
	t.Parallel()
	svc, repo, live, ev, _ := build(t)

	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Format: int32(matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE),
		Status: int32(matchv1.MatchStatus_MATCH_STATUS_CREATED),
		TeamA:  []string{"u1"},
	}, nil)
	repo.EXPECT().AddPlayer(gomock.Any(), "m", "u2", int32(2)).Return(nil)
	repo.EXPECT().UpdateStatus(gomock.Any(), "m", int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE)).Return(nil)
	live.EXPECT().Publish("m", gomock.Any()).Times(2)
	ev.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2)

	st, team, err := svc.JoinMatch(context.Background(), "u2", "m", 0)
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchStatus_MATCH_STATUS_ACTIVE, st)
	assert.Equal(t, int32(2), team)
}

func TestJoinMatch_AlreadyMember(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Format: int32(matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE),
		Status: int32(matchv1.MatchStatus_MATCH_STATUS_CREATED),
		TeamA:  []string{"u1"},
	}, nil)
	_, _, err := svc.JoinMatch(context.Background(), "u1", "m", 0)
	require.ErrorIs(t, err, errs.ErrConflict)
}

func TestJoinMatch_NotJoinable(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Format: int32(matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE),
		Status: int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE),
	}, nil)
	_, _, err := svc.JoinMatch(context.Background(), "u2", "m", 0)
	require.ErrorIs(t, err, errs.ErrFailedPrecondition)
}

func TestJoinMatch_PreferredTeamFullFlipsToOther(t *testing.T) {
	t.Parallel()
	svc, repo, live, ev, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Format: int32(matchv1.MatchFormat_MATCH_FORMAT_TWO_VS_TWO),
		Status: int32(matchv1.MatchStatus_MATCH_STATUS_CREATED),
		TeamA:  []string{"u1", "u2"}, // full
		TeamB:  []string{"u3"},
	}, nil)
	repo.EXPECT().AddPlayer(gomock.Any(), "m", "u4", int32(2)).Return(nil)
	repo.EXPECT().UpdateStatus(gomock.Any(), "m", int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE)).Return(nil)
	live.EXPECT().Publish(gomock.Any(), gomock.Any()).AnyTimes()
	ev.EXPECT().Publish(gomock.Any(), gomock.Any()).AnyTimes()

	_, team, err := svc.JoinMatch(context.Background(), "u4", "m", 1)
	require.NoError(t, err)
	assert.Equal(t, int32(2), team)
}

func TestJoinMatch_NotFound(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{}, repository.ErrNotFound)
	_, _, err := svc.JoinMatch(context.Background(), "u", "m", 0)
	require.ErrorIs(t, err, errs.ErrNotFound)
}

func TestSubmitResult_HappyPath(t *testing.T) {
	t.Parallel()
	svc, repo, live, ev, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID:     "m",
		Status: int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE),
		TeamA:  []string{"u1"}, TeamB: []string{"u2"},
	}, nil)
	repo.EXPECT().SaveResult(gomock.Any(), "m", int32(21), int32(19), "u1",
		int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING)).Return(nil)
	live.EXPECT().Publish("m", gomock.Any())
	ev.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)

	st, err := svc.SubmitResult(context.Background(), "u1", "m", 21, 19)
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING, st)
}

func TestSubmitResult_NegativeScore(t *testing.T) {
	t.Parallel()
	svc, _, _, _, _ := build(t)
	_, err := svc.SubmitResult(context.Background(), "u", "m", -1, 5)
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestSubmitResult_ByNonParticipant(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Status: int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE),
		TeamA: []string{"a"}, TeamB: []string{"b"},
	}, nil)
	_, err := svc.SubmitResult(context.Background(), "stranger", "m", 1, 1)
	require.ErrorIs(t, err, errs.ErrPermissionDenied)
}

func TestConfirmResult_OpponentConfirms(t *testing.T) {
	t.Parallel()
	svc, repo, live, ev, rc := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Status: int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING),
		TeamA: []string{"u1"}, TeamB: []string{"u2"},
		SubmittedByUserID: "u1",
		TeamAScore:        21, TeamBScore: 19,
	}, nil)
	repo.EXPECT().Complete(gomock.Any(), "m").Return(nil)
	rc.EXPECT().CalculateRating(gomock.Any(), gomock.Any()).Return(&ratingv1.CalculateRatingResponse{}, nil)
	live.EXPECT().Publish("m", gomock.Any())
	ev.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)

	st, err := svc.ConfirmResult(context.Background(), "u2", "m", true)
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchStatus_MATCH_STATUS_COMPLETED, st)
}

func TestConfirmResult_SubmitterCannotConfirm(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Status: int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING),
		TeamA: []string{"u1"}, TeamB: []string{"u2"},
		SubmittedByUserID: "u1",
	}, nil)
	_, err := svc.ConfirmResult(context.Background(), "u1", "m", true)
	require.ErrorIs(t, err, errs.ErrPermissionDenied)
}

func TestConfirmResult_RejectReturnsToActive(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Status: int32(matchv1.MatchStatus_MATCH_STATUS_RESULT_PENDING),
		TeamA: []string{"u1"}, TeamB: []string{"u2"},
		SubmittedByUserID: "u1",
	}, nil)
	repo.EXPECT().UpdateStatus(gomock.Any(), "m", int32(matchv1.MatchStatus_MATCH_STATUS_ACTIVE)).Return(nil)
	st, err := svc.ConfirmResult(context.Background(), "u2", "m", false)
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchStatus_MATCH_STATUS_ACTIVE, st)
}

func TestGetMatch_HappyPath(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().GetByID(gomock.Any(), "m").Return(repository.Match{
		ID: "m", Format: 1, Status: 2, TeamA: []string{"u1"}, TeamB: []string{"u2"},
		TeamAScore: 5, TeamBScore: 4,
		CreatedAt: time.Now(),
	}, nil)
	got, err := svc.GetMatch(context.Background(), "m")
	require.NoError(t, err)
	assert.Equal(t, "m", got.GetId())
	assert.Equal(t, int32(5), got.GetTeamAScore())
}

func TestListMyMatches(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := build(t)
	repo.EXPECT().ListByUser(gomock.Any(), "u", int32(0), 10).Return([]repository.Match{
		{ID: "m1", CreatedAt: time.Now()},
		{ID: "m2", CreatedAt: time.Now()},
	}, nil)
	out, err := svc.ListMyMatches(context.Background(), "u", matchv1.MatchStatus_MATCH_STATUS_UNSPECIFIED, 10)
	require.NoError(t, err)
	assert.Len(t, out, 2)
}

// matchkafka is referenced by mocks_test.go via service; the import is needed to ensure tests compile.
var _ = matchkafka.EventMatchCompleted
