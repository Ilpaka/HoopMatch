package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

type inlineTx struct{}

func (inlineTx) WithTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	return fn(ctx, nil)
}

func build(t *testing.T) (*service.Service, *MockRepo) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMockRepo(ctrl)
	return service.New(repo, inlineTx{}), repo
}

func TestCalculate_HappyPath(t *testing.T) {
	t.Parallel()
	svc, repo := build(t)

	repo.EXPECT().GetOrInit(gomock.Any(), "a").Return(repository.PlayerRating{UserID: "a", Rating: 1500}, nil)
	repo.EXPECT().GetOrInit(gomock.Any(), "b").Return(repository.PlayerRating{UserID: "b", Rating: 1500}, nil)
	repo.EXPECT().UpdateAndLogTx(gomock.Any(), gomock.Any(), "m", "a", 1500, gomock.Any(), true).Return(nil)
	repo.EXPECT().UpdateAndLogTx(gomock.Any(), gomock.Any(), "m", "b", 1500, gomock.Any(), false).Return(nil)
	repo.EXPECT().TopN(gomock.Any(), 10).Return([]repository.PlayerRating{}, nil).AnyTimes()

	resp, err := svc.CalculateRating(context.Background(), &ratingv1.CalculateRatingRequest{
		MatchId:        "m",
		TeamAPlayerIds: []string{"a"},
		TeamBPlayerIds: []string{"b"},
		TeamAScore:     21,
		TeamBScore:     19,
	})
	require.NoError(t, err)
	require.Len(t, resp.GetChanges(), 2)
	assert.Greater(t, resp.GetChanges()[0].GetNewRating(), int32(1500))
	assert.Less(t, resp.GetChanges()[1].GetNewRating(), int32(1500))
	// zero-sum invariant
	assert.Equal(t, resp.GetChanges()[0].GetDelta(), -resp.GetChanges()[1].GetDelta())
}

func TestCalculate_EmptyTeams(t *testing.T) {
	t.Parallel()
	svc, _ := build(t)
	_, err := svc.CalculateRating(context.Background(), &ratingv1.CalculateRatingRequest{MatchId: "m"})
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestCalculate_MissingMatchID(t *testing.T) {
	t.Parallel()
	svc, _ := build(t)
	_, err := svc.CalculateRating(context.Background(), &ratingv1.CalculateRatingRequest{
		TeamAPlayerIds: []string{"a"}, TeamBPlayerIds: []string{"b"},
	})
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestGetLeaderboard(t *testing.T) {
	t.Parallel()
	svc, repo := build(t)
	repo.EXPECT().TopN(gomock.Any(), 5).Return([]repository.PlayerRating{
		{UserID: "u1", Rating: 1700, Wins: 5, Losses: 1, GamesPlayed: 6},
	}, nil)
	out, err := svc.GetLeaderboard(context.Background(), 5)
	require.NoError(t, err)
	require.Len(t, out, 1)
	assert.Equal(t, int32(1700), out[0].GetRating())
}

func TestSubscribe_ReceivesUpdate(t *testing.T) {
	t.Parallel()
	svc, repo := build(t)
	repo.EXPECT().GetOrInit(gomock.Any(), "a").Return(repository.PlayerRating{UserID: "a", Rating: 1500}, nil)
	repo.EXPECT().GetOrInit(gomock.Any(), "b").Return(repository.PlayerRating{UserID: "b", Rating: 1500}, nil)
	repo.EXPECT().UpdateAndLogTx(gomock.Any(), gomock.Any(), "m", "a", 1500, gomock.Any(), true).Return(nil)
	repo.EXPECT().UpdateAndLogTx(gomock.Any(), gomock.Any(), "m", "b", 1500, gomock.Any(), false).Return(nil)
	repo.EXPECT().TopN(gomock.Any(), 10).Return([]repository.PlayerRating{{UserID: "a", Rating: 1516}}, nil)

	ch, cancel := svc.Subscribe()
	defer cancel()

	_, err := svc.CalculateRating(context.Background(), &ratingv1.CalculateRatingRequest{
		MatchId:        "m",
		TeamAPlayerIds: []string{"a"},
		TeamBPlayerIds: []string{"b"},
		TeamAScore:     1, TeamBScore: 0,
	})
	require.NoError(t, err)

	select {
	case upd := <-ch:
		require.NotEmpty(t, upd.GetTop())
		assert.Equal(t, "a", upd.GetTop()[0].GetUserId())
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive update")
	}
}

func TestSubscribe_CancelClosesChannel(t *testing.T) {
	t.Parallel()
	svc, _ := build(t)
	ch, cancel := svc.Subscribe()
	cancel()
	_, ok := <-ch
	assert.False(t, ok)
}
