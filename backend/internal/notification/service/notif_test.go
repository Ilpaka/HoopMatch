package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
)

func TestSendDelivers(t *testing.T) {
	t.Parallel()
	h := hub.New(4)
	svc := service.New(h)
	sub, cancel := svc.Subscribe("u")
	defer cancel()

	id := svc.Send(context.Background(), "u",
		notificationv1.NotificationType_NOTIFICATION_TYPE_MATCH_STARTED,
		"hi", "you started", map[string]string{"match_id": "m1"})
	require.NotEmpty(t, id)

	select {
	case n := <-sub.Events:
		assert.Equal(t, id, n.GetId())
		assert.Equal(t, "u", n.GetUserId())
		assert.Equal(t, "hi", n.GetTitle())
		assert.Equal(t, "m1", n.GetPayload()["match_id"])
	case <-time.After(time.Second):
		t.Fatal("no notification")
	}
}

func TestSendIgnoredWhenNoSubscribers(t *testing.T) {
	t.Parallel()
	h := hub.New(4)
	svc := service.New(h)
	id := svc.Send(context.Background(), "ghost", notificationv1.NotificationType_NOTIFICATION_TYPE_RATING_CHANGED, "", "", nil)
	assert.NotEmpty(t, id)
}
