package transport

import (
	"errors"
	"io"
	"time"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/livehub"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

// LiveServer implements matchv1.MatchLiveServiceServer.
type LiveServer struct {
	matchv1.UnimplementedMatchLiveServiceServer
	svc *service.MatchService
	hub *livehub.Hub
}

// NewLiveServer constructs the live streaming handler.
func NewLiveServer(svc *service.MatchService, hub *livehub.Hub) *LiveServer {
	return &LiveServer{svc: svc, hub: hub}
}

// WatchMatch is a server-streaming RPC: one request, stream of MatchEvent.
func (s *LiveServer) WatchMatch(req *matchv1.WatchMatchRequest, stream matchv1.MatchLiveService_WatchMatchServer) error {
	if _, err := requireUID(stream.Context()); err != nil {
		return err
	}
	if req.GetMatchId() == "" {
		return errs.Invalid("match_id required")
	}
	sub := s.hub.Subscribe(req.GetMatchId())
	defer s.hub.Unsubscribe(req.GetMatchId(), sub.ID)

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-sub.Done:
			return nil
		case ev := <-sub.Events:
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// SubmitEvents is a client-streaming RPC: stream of PlayerEvent, one response.
func (s *LiveServer) SubmitEvents(stream matchv1.MatchLiveService_SubmitEventsServer) error {
	uid, err := requireUID(stream.Context())
	if err != nil {
		return err
	}
	var accepted int32
	var matchID string
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&matchv1.SubmitEventsResponse{
				AcceptedCount: accepted,
				FinalStatus:   matchv1.MatchStatus_MATCH_STATUS_UNSPECIFIED,
			})
		}
		if err != nil {
			return err
		}
		if matchID == "" {
			matchID = ev.GetMatchId()
		} else if ev.GetMatchId() != matchID {
			return errs.Invalid("match_id changed mid-stream")
		}
		s.handle(uid, ev)
		accepted++
	}
}

// LiveSession is a bidirectional-streaming RPC: PlayerEvents in, MatchEvents out.
func (s *LiveServer) LiveSession(stream matchv1.MatchLiveService_LiveSessionServer) error {
	ctx := stream.Context()
	uid, err := requireUID(ctx)
	if err != nil {
		return err
	}

	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	matchID := first.GetMatchId()
	if matchID == "" {
		return errs.Invalid("match_id required in first event")
	}

	sub := s.hub.Subscribe(matchID)
	defer s.hub.Unsubscribe(matchID, sub.ID)

	clientErr := make(chan error, 1)
	go func() {
		s.handle(uid, first)
		for {
			ev, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				clientErr <- nil
				return
			}
			if err != nil {
				clientErr <- err
				return
			}
			if ev.GetMatchId() != matchID {
				clientErr <- errs.Invalid("match_id changed mid-stream")
				return
			}
			s.handle(uid, ev)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-clientErr:
			return err
		case <-sub.Done:
			return nil
		case ev := <-sub.Events:
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// handle converts a PlayerEvent into a MatchEvent and pushes it through the hub.
// Domain transitions (result submitted/confirmed) are intentionally NOT routed here:
// those operations are exposed as unary RPCs to keep authorisation & DB writes simple.
func (s *LiveServer) handle(uid string, ev *matchv1.PlayerEvent) {
	if ev == nil {
		return
	}
	now := time.Now().Unix()
	var t matchv1.MatchEventType
	switch ev.GetType() {
	case matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY:
		t = matchv1.MatchEventType_MATCH_EVENT_TYPE_PLAYER_READY
	case matchv1.PlayerEventType_PLAYER_EVENT_TYPE_SCORE_CHANGED:
		t = matchv1.MatchEventType_MATCH_EVENT_TYPE_SCORE_UPDATED
	default:
		return
	}
	s.svc.PushLiveEvent(ev.GetMatchId(), &matchv1.MatchEvent{
		MatchId:       ev.GetMatchId(),
		Type:          t,
		ActorUserId:   uid,
		TeamAScore:    ev.GetTeamAScore(),
		TeamBScore:    ev.GetTeamBScore(),
		EmittedAtUnix: now,
	})
}
