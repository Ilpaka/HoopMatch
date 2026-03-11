package transport_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/transport"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	"github.com/ilyapanov/hoopmatch/backend/pkg/testutil"
)

type fakeRepo struct {
	defaults map[string]int
	top      []repository.PlayerRating
}

func (f *fakeRepo) GetOrInit(_ context.Context, uid string) (repository.PlayerRating, error) {
	r := 1200
	if v, ok := f.defaults[uid]; ok {
		r = v
	}
	return repository.PlayerRating{UserID: uid, Rating: r}, nil
}
func (f *fakeRepo) UpdateAndLogTx(_ context.Context, _ pgx.Tx, _ string, _ string, _ int, _ int, _ bool) error {
	return nil
}
func (f *fakeRepo) TopN(_ context.Context, _ int) ([]repository.PlayerRating, error) {
	return f.top, nil
}
func (f *fakeRepo) MarkProcessed(_ context.Context, _ pgx.Tx, _, _ string) (bool, error) {
	return true, nil
}

type inlineTx struct{}

func (inlineTx) WithTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	return fn(ctx, nil)
}

type allowAll struct{ uid string }

func (a allowAll) ValidateToken(_ context.Context, _ string) (string, error) { return a.uid, nil }

func boot(t *testing.T) (ratingv1.RatingServiceClient, *fakeRepo) {
	t.Helper()
	repo := &fakeRepo{
		defaults: map[string]int{"a": 1500, "b": 1500},
		top:      []repository.PlayerRating{{UserID: "a", Rating: 1516}, {UserID: "b", Rating: 1484}},
	}
	svc := service.New(repo, inlineTx{})

	bs := testutil.NewBufServer(
		grpc.ChainUnaryInterceptor(interceptors.UnaryAuth(allowAll{uid: "x"})),
		grpc.ChainStreamInterceptor(interceptors.StreamAuth(allowAll{uid: "x"})),
	)
	ratingv1.RegisterRatingServiceServer(bs.Server, transport.NewServer(svc))
	bs.Start(t)
	return ratingv1.NewRatingServiceClient(bs.Dial(t)), repo
}

func authCtx() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer t")
}

func TestCalculateRating(t *testing.T) {
	t.Parallel()
	c, _ := boot(t)
	resp, err := c.CalculateRating(authCtx(), &ratingv1.CalculateRatingRequest{
		MatchId:        "m1",
		TeamAPlayerIds: []string{"a"},
		TeamBPlayerIds: []string{"b"},
		TeamAScore:     21, TeamBScore: 19,
	})
	require.NoError(t, err)
	require.Len(t, resp.GetChanges(), 2)
}

func TestCalculateRating_Invalid(t *testing.T) {
	t.Parallel()
	c, _ := boot(t)
	_, err := c.CalculateRating(authCtx(), &ratingv1.CalculateRatingRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestGetLeaderboard(t *testing.T) {
	t.Parallel()
	c, _ := boot(t)
	resp, err := c.GetLeaderboard(authCtx(), &ratingv1.GetLeaderboardRequest{Limit: 5})
	require.NoError(t, err)
	require.Len(t, resp.GetTop(), 2)
	assert.Equal(t, "a", resp.GetTop()[0].GetUserId())
}

func TestWatchLeaderboard(t *testing.T) {
	t.Parallel()
	c, _ := boot(t)

	ctx, cancel := context.WithCancel(authCtx())
	defer cancel()
	stream, err := c.WatchLeaderboard(ctx, &ratingv1.WatchLeaderboardRequest{TopN: 10})
	require.NoError(t, err)

	// Allow subscription to register before triggering an update.
	time.Sleep(50 * time.Millisecond)
	_, err = c.CalculateRating(authCtx(), &ratingv1.CalculateRatingRequest{
		MatchId: "m", TeamAPlayerIds: []string{"a"}, TeamBPlayerIds: []string{"b"},
		TeamAScore: 1, TeamBScore: 0,
	})
	require.NoError(t, err)

	upd, err := stream.Recv()
	require.NoError(t, err)
	assert.NotEmpty(t, upd.GetTop())
}
