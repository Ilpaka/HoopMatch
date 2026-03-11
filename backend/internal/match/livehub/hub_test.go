package livehub_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/livehub"
)

func TestSubscribePublish(t *testing.T) {
	t.Parallel()
	h := livehub.New(8)

	sub := h.Subscribe("m1")
	defer h.Unsubscribe("m1", sub.ID)

	ev := &matchv1.MatchEvent{MatchId: "m1", Type: matchv1.MatchEventType_MATCH_EVENT_TYPE_PLAYER_JOINED}
	h.Publish("m1", ev)

	select {
	case got := <-sub.Events:
		assert.Same(t, ev, got)
	case <-time.After(time.Second):
		t.Fatal("expected event")
	}
}

func TestUnsubscribeSignalsDone(t *testing.T) {
	t.Parallel()
	h := livehub.New(4)
	sub := h.Subscribe("m1")
	h.Unsubscribe("m1", sub.ID)

	select {
	case <-sub.Done:
	case <-time.After(time.Second):
		t.Fatal("Done should be closed after Unsubscribe")
	}
}

func TestPublishAfterUnsubscribeIsSkipped(t *testing.T) {
	t.Parallel()
	h := livehub.New(8)
	sub := h.Subscribe("m1")
	h.Unsubscribe("m1", sub.ID)

	// Should NOT panic and should NOT enqueue anything.
	require.NotPanics(t, func() {
		h.Publish("m1", &matchv1.MatchEvent{MatchId: "m1"})
	})
	select {
	case <-sub.Events:
		t.Fatal("event should not be delivered after Unsubscribe")
	default:
	}
}

func TestPublishWithNoSubscribers(t *testing.T) {
	t.Parallel()
	h := livehub.New(4)
	require.NotPanics(t, func() {
		h.Publish("none", &matchv1.MatchEvent{MatchId: "none"})
	})
}

func TestUnsubscribeIdempotent(t *testing.T) {
	t.Parallel()
	h := livehub.New(4)
	sub := h.Subscribe("m1")
	h.Unsubscribe("m1", sub.ID)
	require.NotPanics(t, func() { h.Unsubscribe("m1", sub.ID) })
	require.NotPanics(t, func() { h.Unsubscribe("never", "noop") })
}

func TestPublishDropsToSlowSubscriber(t *testing.T) {
	t.Parallel()
	h := livehub.New(1)
	sub := h.Subscribe("m")
	defer h.Unsubscribe("m", sub.ID)

	for i := 0; i < 10; i++ {
		h.Publish("m", &matchv1.MatchEvent{MatchId: "m"})
	}
	assert.GreaterOrEqual(t, h.Dropped(), uint64(9))
	select {
	case <-sub.Events:
	case <-time.After(time.Second):
		t.Fatal("expected at least one event")
	}
}

func TestCloseAll(t *testing.T) {
	t.Parallel()
	h := livehub.New(4)
	a := h.Subscribe("m")
	b := h.Subscribe("m")
	h.CloseAll("m")

	for _, s := range []livehub.Subscription{a, b} {
		select {
		case <-s.Done:
		case <-time.After(time.Second):
			t.Fatal("Done not closed by CloseAll")
		}
	}
	assert.Equal(t, 0, h.Len("m"))
}

func TestConcurrent_HighFanOut(t *testing.T) {
	t.Parallel()
	const matchID = "m"
	const nSubs = 100
	const nMsgs = 500

	h := livehub.New(nMsgs * 2)
	subs := make([]livehub.Subscription, nSubs)
	for i := 0; i < nSubs; i++ {
		subs[i] = h.Subscribe(matchID)
	}

	var received atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < nSubs; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-subs[i].Events:
					received.Add(1)
				case <-subs[i].Done:
					return
				}
			}
		}()
	}

	for i := 0; i < nMsgs; i++ {
		h.Publish(matchID, &matchv1.MatchEvent{MatchId: matchID})
	}

	// Allow consumers to drain.
	time.Sleep(100 * time.Millisecond)

	for _, s := range subs {
		h.Unsubscribe(matchID, s.ID)
	}
	wg.Wait()

	assert.Equal(t, uint64(0), h.Dropped())
	assert.Equal(t, uint64(nSubs*nMsgs), received.Load())
}

func TestConcurrent_MixedOps(t *testing.T) {
	t.Parallel()
	const matchID = "m"
	h := livehub.New(8)
	stop := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				h.Publish(matchID, &matchv1.MatchEvent{MatchId: matchID})
			}
		}
	}()

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := h.Subscribe(matchID)
			for j := 0; j < 5; j++ {
				select {
				case <-s.Events:
				case <-s.Done:
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			h.Unsubscribe(matchID, s.ID)
		}()
	}

	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}
