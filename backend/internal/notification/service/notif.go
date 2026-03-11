// Package service is the notification business layer.
package service

import (
	"context"
	"time"

	"github.com/google/uuid"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
)

// Service emits and routes notifications via an in-memory hub.
type Service struct {
	hub *hub.Hub
	now func() time.Time
}

// New constructs a Service over the given hub.
func New(h *hub.Hub) *Service { return &Service{hub: h, now: time.Now} }

// Send composes a notification, assigns an id and timestamp, and routes it via the hub.
func (s *Service) Send(_ context.Context, userID string, t notificationv1.NotificationType, title, body string, payload map[string]string) string {
	n := &notificationv1.Notification{
		Id:            uuid.NewString(),
		UserId:        userID,
		Type:          t,
		Title:         title,
		Body:          body,
		Payload:       payload,
		EmittedAtUnix: s.now().Unix(),
	}
	s.hub.Publish(n)
	return n.Id
}

// Subscribe wraps hub.Subscribe.
func (s *Service) Subscribe(userID string) (hub.Subscription, func()) {
	return s.hub.Subscribe(userID)
}
