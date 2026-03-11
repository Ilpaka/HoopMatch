package transport_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/livehub"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/transport"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	"github.com/ilyapanov/hoopmatch/backend/pkg/testutil"
)

// --- in-memory repo to drive deterministic tests ---

type memRepo struct {
	mu sync.Mutex
	m  map[string]repository.Match
}

func newMemRepo() *memRepo { return &memRepo{m: make(map[string]repository.Match)} }

func (r *memRepo) Create(_ context.Context, m repository.Match) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[m.ID] = m
	return nil
}
func (r *memRepo) GetByID(_ context.Context, id string) (repository.Match, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.m[id]
	if !ok {
		return repository.Match{}, repository.ErrNotFound
	}
	return m, nil
}
func (r *memRepo) UpdateStatus(_ context.Context, id string, status int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.m[id]
	if !ok {
		return repository.ErrNotFound
	}
	m.Status = status
	r.m[id] = m
	return nil
}
func (r *memRepo) AddPlayer(_ context.Context, id, uid string, team int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.m[id]
	if !ok {
		return repository.ErrNotFound
	}
	if team == 1 {
		m.TeamA = append(m.TeamA, uid)
	} else {
		m.TeamB = append(m.TeamB, uid)
	}
	r.m[id] = m
	return nil
}
func (r *memRepo) SaveResult(_ context.Context, id string, a, b int32, by string, status int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.m[id]
	if !ok {
		return repository.ErrNotFound
	}
	m.TeamAScore = a
	m.TeamBScore = b
	m.SubmittedByUserID = by
	m.Status = status
	r.m[id] = m
	return nil
}
func (r *memRepo) Complete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.m[id]
	if !ok {
		return repository.ErrNotFound
	}
	m.Status = int32(matchv1.MatchStatus_MATCH_STATUS_COMPLETED)
	now := time.Now()
	m.CompletedAt = &now
	r.m[id] = m
	return nil
}
func (r *memRepo) ListByUser(_ context.Context, uid string, _ int32, limit int) ([]repository.Match, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []repository.Match{}
	for _, m := range r.m {
		if m.CreatorID == uid {
			out = append(out, m)
		}
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// always-allow auth validator
type allowAll struct{ uid string }

func (a allowAll) ValidateToken(_ context.Context, _ string) (string, error) { return a.uid, nil }

func boot(t *testing.T, uid string) (matchv1.MatchServiceClient, matchv1.MatchLiveServiceClient, *livehub.Hub) {
	t.Helper()
	repo := newMemRepo()
	hub := livehub.New(64)
	svc := service.New(repo, &hubAdapter{hub: hub}, matchkafka.Noop{}, nil)

	bs := testutil.NewBufServer(
		grpc.ChainUnaryInterceptor(interceptors.UnaryAuth(allowAll{uid: uid})),
		grpc.ChainStreamInterceptor(interceptors.StreamAuth(allowAll{uid: uid})),
	)
	matchv1.RegisterMatchServiceServer(bs.Server, transport.NewMatchServer(svc))
	matchv1.RegisterMatchLiveServiceServer(bs.Server, transport.NewLiveServer(svc, hub))
	bs.Start(t)
	conn := bs.Dial(t)
	return matchv1.NewMatchServiceClient(conn), matchv1.NewMatchLiveServiceClient(conn), hub
}

// hubAdapter satisfies service.LivePublisher
type hubAdapter struct{ hub *livehub.Hub }

func (h *hubAdapter) Publish(matchID string, ev *matchv1.MatchEvent) { h.hub.Publish(matchID, ev) }

func authCtx() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer x")
}

func TestMatch_HappyPath_Unary(t *testing.T) {
	t.Parallel()
	c, _, _ := boot(t, "creator")

	cm, err := c.CreateMatch(authCtx(), &matchv1.CreateMatchRequest{Format: matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE})
	require.NoError(t, err)
	assert.NotEmpty(t, cm.GetMatchId())

	got, err := c.GetMatch(authCtx(), &matchv1.GetMatchRequest{MatchId: cm.GetMatchId()})
	require.NoError(t, err)
	assert.Equal(t, "creator", got.GetMatch().GetCreatorId())
}

func TestMatch_CreateInvalidFormat(t *testing.T) {
	t.Parallel()
	c, _, _ := boot(t, "u")
	_, err := c.CreateMatch(authCtx(), &matchv1.CreateMatchRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestMatch_GetNotFound(t *testing.T) {
	t.Parallel()
	c, _, _ := boot(t, "u")
	_, err := c.GetMatch(authCtx(), &matchv1.GetMatchRequest{MatchId: "missing"})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestWatchMatch_ServerStreaming(t *testing.T) {
	t.Parallel()
	mc, lc, hub := boot(t, "u1")

	cm, err := mc.CreateMatch(authCtx(), &matchv1.CreateMatchRequest{Format: matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(authCtx())
	defer cancel()
	stream, err := lc.WatchMatch(ctx, &matchv1.WatchMatchRequest{MatchId: cm.GetMatchId()})
	require.NoError(t, err)

	// allow subscription to register
	assert.Eventually(t, func() bool { return hub.Len(cm.GetMatchId()) == 1 }, time.Second, 10*time.Millisecond)

	go hub.Publish(cm.GetMatchId(), &matchv1.MatchEvent{MatchId: cm.GetMatchId(), Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_PLAYER_JOINED})

	ev, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchEventType_MATCH_EVENT_TYPE_PLAYER_JOINED, ev.GetType())
}

func TestWatchMatch_MissingID(t *testing.T) {
	t.Parallel()
	_, lc, _ := boot(t, "u1")
	stream, err := lc.WatchMatch(authCtx(), &matchv1.WatchMatchRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSubmitEvents_ClientStreaming(t *testing.T) {
	t.Parallel()
	mc, lc, hub := boot(t, "u")
	cm, err := mc.CreateMatch(authCtx(), &matchv1.CreateMatchRequest{Format: matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE})
	require.NoError(t, err)

	// subscribe so we can verify the live publish
	sub := hub.Subscribe(cm.GetMatchId())
	defer hub.Unsubscribe(cm.GetMatchId(), sub.ID)

	stream, err := lc.SubmitEvents(authCtx())
	require.NoError(t, err)

	for i := 0; i < 3; i++ {
		require.NoError(t, stream.Send(&matchv1.PlayerEvent{
			MatchId:    cm.GetMatchId(),
			Type:       matchv1.PlayerEventType_PLAYER_EVENT_TYPE_SCORE_CHANGED,
			TeamAScore: int32(i + 1),
		}))
	}
	resp, err := stream.CloseAndRecv()
	require.NoError(t, err)
	assert.Equal(t, int32(3), resp.GetAcceptedCount())

	// expect at least one delivered event
	received := 0
loop:
	for {
		select {
		case <-sub.Events:
			received++
			if received == 3 {
				break loop
			}
		case <-time.After(time.Second):
			t.Fatalf("only got %d events", received)
		}
	}
}

func TestSubmitEvents_MismatchedMatchID(t *testing.T) {
	t.Parallel()
	_, lc, _ := boot(t, "u")
	stream, err := lc.SubmitEvents(authCtx())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&matchv1.PlayerEvent{MatchId: "a", Type: matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY}))
	require.NoError(t, stream.Send(&matchv1.PlayerEvent{MatchId: "b", Type: matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY}))
	_, err = stream.CloseAndRecv()
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestLiveSession_BidirectionalStreaming(t *testing.T) {
	t.Parallel()
	mc, lc, _ := boot(t, "u")
	cm, err := mc.CreateMatch(authCtx(), &matchv1.CreateMatchRequest{Format: matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(authCtx())
	defer cancel()
	stream, err := lc.LiveSession(ctx)
	require.NoError(t, err)

	// Send first event to bind match_id.
	require.NoError(t, stream.Send(&matchv1.PlayerEvent{
		MatchId:    cm.GetMatchId(),
		Type:       matchv1.PlayerEventType_PLAYER_EVENT_TYPE_SCORE_CHANGED,
		TeamAScore: 1,
	}))

	// Read back an event (our own SCORE_UPDATED should reach us).
	ev, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, matchv1.MatchEventType_MATCH_EVENT_TYPE_SCORE_UPDATED, ev.GetType())
	assert.Equal(t, int32(1), ev.GetTeamAScore())

	// Close client side; server should return.
	require.NoError(t, stream.CloseSend())
	for {
		_, err := stream.Recv()
		if err == nil {
			continue
		}
		if errors.Is(err, io.EOF) {
			return
		}
		require.NoError(t, err)
		return
	}
}

func TestLiveSession_MissingMatchID(t *testing.T) {
	t.Parallel()
	_, lc, _ := boot(t, "u")
	stream, err := lc.LiveSession(authCtx())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&matchv1.PlayerEvent{Type: matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY}))
	_, err = stream.Recv()
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
