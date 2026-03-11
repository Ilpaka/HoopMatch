package hub_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
)

func TestPublishToUser(t *testing.T) {
	t.Parallel()
	h := hub.New(8)
	sub, cancel := h.Subscribe("u1")
	defer cancel()

	n := &notificationv1.Notification{UserId: "u1", Title: "hi"}
	h.Publish(n)

	select {
	case got := <-sub.Events:
		assert.Same(t, n, got)
	case <-time.After(time.Second):
		t.Fatal("no event")
	}
}

func TestPublishWrongUser(t *testing.T) {
	t.Parallel()
	h := hub.New(4)
	sub, cancel := h.Subscribe("u1")
	defer cancel()
	h.Publish(&notificationv1.Notification{UserId: "other"})
	select {
	case <-sub.Events:
		t.Fatal("should not deliver")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestCancelClosesDone(t *testing.T) {
	t.Parallel()
	h := hub.New(4)
	sub, cancel := h.Subscribe("u")
	cancel()
	select {
	case <-sub.Done:
	case <-time.After(time.Second):
		t.Fatal("Done not closed")
	}
	assert.Equal(t, 0, h.Len("u"))
}

func TestPublishNilDoesNotPanic(t *testing.T) {
	t.Parallel()
	h := hub.New(4)
	require.NotPanics(t, func() { h.Publish(nil) })
}

func TestConcurrent_FanOut(t *testing.T) {
	t.Parallel()
	h := hub.New(256)

	var wg sync.WaitGroup
	var got atomic.Uint64
	const subs = 20
	const msgs = 100

	cancels := make([]func(), subs)
	for i := 0; i < subs; i++ {
		s, c := h.Subscribe("u")
		cancels[i] = c
		wg.Add(1)
		go func(s hub.Subscription) {
			defer wg.Done()
			for {
				select {
				case <-s.Events:
					got.Add(1)
				case <-s.Done:
					return
				}
			}
		}(s)
	}

	for i := 0; i < msgs; i++ {
		h.Publish(&notificationv1.Notification{UserId: "u"})
	}
	time.Sleep(100 * time.Millisecond)
	for _, c := range cancels {
		c()
	}
	wg.Wait()
	assert.Equal(t, uint64(subs*msgs), got.Load())
}
