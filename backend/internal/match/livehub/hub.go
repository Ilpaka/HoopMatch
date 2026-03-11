// Package livehub is an in-memory fan-out broker for match live events.
// One match → many subscribers; one publisher writes, every subscriber reads.
// Slow subscribers do not block fast ones (non-blocking send with drop policy).
//
// Subscribers are signalled via two channels: Events (data) and Done (closed
// on Unsubscribe). The Events channel is never closed by the hub — a published
// event after Unsubscribe is dropped via the Done channel select case, which
// avoids the classic "send on closed channel" race.
package livehub

import (
	"sync"

	"github.com/google/uuid"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
)

// Subscription is the consumer-facing handle.
type Subscription struct {
	ID     string
	Events <-chan *matchv1.MatchEvent
	Done   <-chan struct{}
}

type subscriber struct {
	id   string
	ch   chan *matchv1.MatchEvent
	done chan struct{}
	once sync.Once
}

func (s *subscriber) close() {
	s.once.Do(func() { close(s.done) })
}

// Hub fans out MatchEvents to all subscribers of a match id.
type Hub struct {
	mu         sync.RWMutex
	subs       map[string][]*subscriber
	bufferSize int
	dropped    uint64
}

// New creates a Hub with the given per-subscriber buffer size.
// bufferSize must be > 0; values <= 0 default to 32.
func New(bufferSize int) *Hub {
	if bufferSize <= 0 {
		bufferSize = 32
	}
	return &Hub{
		subs:       make(map[string][]*subscriber),
		bufferSize: bufferSize,
	}
}

// Subscribe registers a new subscriber for matchID.
// The caller MUST call Unsubscribe(matchID, sub.ID) to release resources.
func (h *Hub) Subscribe(matchID string) Subscription {
	s := &subscriber{
		id:   uuid.NewString(),
		ch:   make(chan *matchv1.MatchEvent, h.bufferSize),
		done: make(chan struct{}),
	}
	h.mu.Lock()
	h.subs[matchID] = append(h.subs[matchID], s)
	h.mu.Unlock()
	return Subscription{ID: s.id, Events: s.ch, Done: s.done}
}

// Unsubscribe removes a subscriber and signals its Done channel.
// Safe to call multiple times; subsequent calls are no-ops.
func (h *Hub) Unsubscribe(matchID, subID string) {
	h.mu.Lock()
	subs := h.subs[matchID]
	var target *subscriber
	for i, s := range subs {
		if s.id == subID {
			target = s
			h.subs[matchID] = append(subs[:i], subs[i+1:]...)
			if len(h.subs[matchID]) == 0 {
				delete(h.subs, matchID)
			}
			break
		}
	}
	h.mu.Unlock()
	if target != nil {
		target.close()
	}
}

// Publish delivers an event to all current subscribers of matchID.
// If a subscriber's buffer is full, the event is dropped for that subscriber.
// If a subscriber was just unsubscribed, the event is silently skipped.
func (h *Hub) Publish(matchID string, ev *matchv1.MatchEvent) {
	h.mu.RLock()
	subs := h.subs[matchID]
	clone := make([]*subscriber, len(subs))
	copy(clone, subs)
	h.mu.RUnlock()

	for _, s := range clone {
		select {
		case <-s.done:
			// subscriber gone — skip
		case s.ch <- ev:
		default:
			// buffer full — drop and count
			h.mu.Lock()
			h.dropped++
			h.mu.Unlock()
		}
	}
}

// CloseAll signals every subscriber's Done channel and removes them from the map.
func (h *Hub) CloseAll(matchID string) {
	h.mu.Lock()
	subs := h.subs[matchID]
	delete(h.subs, matchID)
	h.mu.Unlock()
	for _, s := range subs {
		s.close()
	}
}

// Dropped reports the number of events dropped due to full subscriber buffers.
func (h *Hub) Dropped() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.dropped
}

// Len returns the number of active subscribers for the match.
func (h *Hub) Len(matchID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs[matchID])
}
