// Package hub fans notifications out to user subscribers.
package hub

import (
	"sync"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
)

// Subscription is the consumer-facing handle.
type Subscription struct {
	Events <-chan *notificationv1.Notification
	Done   <-chan struct{}
}

type subscriber struct {
	ch   chan *notificationv1.Notification
	done chan struct{}
	once sync.Once
}

func (s *subscriber) close() { s.once.Do(func() { close(s.done) }) }

// Hub routes notifications by user id.
type Hub struct {
	mu      sync.RWMutex
	subs    map[string][]*subscriber
	bufSize int
}

// New creates a Hub with the given per-subscriber buffer (defaults to 16).
func New(bufSize int) *Hub {
	if bufSize <= 0 {
		bufSize = 16
	}
	return &Hub{subs: make(map[string][]*subscriber), bufSize: bufSize}
}

// Subscribe registers a new subscriber for userID.
// Returns the subscription and a cancel function to unsubscribe.
func (h *Hub) Subscribe(userID string) (Subscription, func()) {
	s := &subscriber{
		ch:   make(chan *notificationv1.Notification, h.bufSize),
		done: make(chan struct{}),
	}
	h.mu.Lock()
	h.subs[userID] = append(h.subs[userID], s)
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		subs := h.subs[userID]
		for i, x := range subs {
			if x == s {
				h.subs[userID] = append(subs[:i], subs[i+1:]...)
				if len(h.subs[userID]) == 0 {
					delete(h.subs, userID)
				}
				break
			}
		}
		h.mu.Unlock()
		s.close()
	}
	return Subscription{Events: s.ch, Done: s.done}, cancel
}

// Publish delivers a notification to every subscriber of n.UserId.
func (h *Hub) Publish(n *notificationv1.Notification) {
	if n == nil {
		return
	}
	h.mu.RLock()
	subs := h.subs[n.GetUserId()]
	clone := make([]*subscriber, len(subs))
	copy(clone, subs)
	h.mu.RUnlock()
	for _, s := range clone {
		select {
		case <-s.done:
		case s.ch <- n:
		default:
			// drop on full buffer
		}
	}
}

// Len returns subscriber count for a user.
func (h *Hub) Len(userID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs[userID])
}
