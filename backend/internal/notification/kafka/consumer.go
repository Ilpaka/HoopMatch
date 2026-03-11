// Package kafka turns match events into user notifications.
package kafka

import (
	"context"
	"encoding/json"

	"go.uber.org/zap"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

// ConsumerName is used for telemetry / log labels.
const ConsumerName = "notification-service"

// Consumer turns events into in-memory notifications.
type Consumer struct {
	consumer *pkgkafka.Consumer
	svc      *service.Service
	log      *zap.Logger
}

// New constructs a Consumer.
func New(c *pkgkafka.Consumer, svc *service.Service, log *zap.Logger) *Consumer {
	return &Consumer{consumer: c, svc: svc, log: log}
}

// Run blocks until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	return c.consumer.Run(ctx, c.handle)
}

// Close releases the underlying consumer.
func (c *Consumer) Close() error { return c.consumer.Close() }

func (c *Consumer) handle(ctx context.Context, m pkgkafka.Message) error {
	t := matchkafka.EventType(m.Headers["event_type"])
	var ev matchkafka.Event
	if err := json.Unmarshal(m.Value, &ev); err != nil {
		c.log.Warn("notif consumer: bad json", zap.Error(err))
		return nil
	}

	switch t {
	case matchkafka.EventMatchStarted:
		for _, uid := range append(ev.TeamA, ev.TeamB...) {
			c.svc.Send(ctx, uid,
				notificationv1.NotificationType_NOTIFICATION_TYPE_MATCH_STARTED,
				"Your match has started",
				"Good luck!",
				map[string]string{"match_id": ev.MatchID},
			)
		}
	case matchkafka.EventResultSubmitted:
		for _, uid := range append(ev.TeamA, ev.TeamB...) {
			if uid == ev.ActorUserID {
				continue
			}
			c.svc.Send(ctx, uid,
				notificationv1.NotificationType_NOTIFICATION_TYPE_RESULT_SUBMITTED,
				"Result needs confirmation",
				"Open the app to confirm the score.",
				map[string]string{"match_id": ev.MatchID},
			)
		}
	case matchkafka.EventMatchCompleted:
		for _, uid := range append(ev.TeamA, ev.TeamB...) {
			c.svc.Send(ctx, uid,
				notificationv1.NotificationType_NOTIFICATION_TYPE_RESULT_CONFIRMED,
				"Match completed",
				"Your rating has been updated.",
				map[string]string{"match_id": ev.MatchID},
			)
		}
	case matchkafka.EventMatchCancelled:
		for _, uid := range append(ev.TeamA, ev.TeamB...) {
			c.svc.Send(ctx, uid,
				notificationv1.NotificationType_NOTIFICATION_TYPE_MATCH_CANCELLED,
				"Match cancelled",
				"",
				map[string]string{"match_id": ev.MatchID},
			)
		}
	}
	return nil
}
