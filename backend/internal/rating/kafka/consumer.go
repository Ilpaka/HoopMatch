// Package kafka consumes match domain events for the rating service.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

// ConsumerName is used as the dedup namespace for the processed_events table.
const ConsumerName = "rating-service"

// RatingService is the minimal interface this consumer needs.
type RatingService interface {
	CalculateRating(ctx context.Context, in *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error)
}

// Consumer wires a kafka consumer with the idempotent helper and rating service.
type Consumer struct {
	consumer *pkgkafka.Consumer
	idem     *pkgkafka.Idempotent
	rating   RatingService
	log      *zap.Logger
}

// New constructs a Consumer ready to be Run.
func New(consumer *pkgkafka.Consumer, idem *pkgkafka.Idempotent, rating RatingService, log *zap.Logger) *Consumer {
	return &Consumer{consumer: consumer, idem: idem, rating: rating, log: log}
}

// Run blocks until ctx is cancelled or the consumer returns.
func (c *Consumer) Run(ctx context.Context) error {
	return c.consumer.Run(ctx, c.handle)
}

// Close releases the underlying consumer.
func (c *Consumer) Close() error { return c.consumer.Close() }

func (c *Consumer) handle(ctx context.Context, m pkgkafka.Message) error {
	eventType := m.Headers["event_type"]
	if matchkafka.EventType(eventType) != matchkafka.EventMatchCompleted {
		return nil // ignore non-completed events
	}
	var ev matchkafka.Event
	if err := json.Unmarshal(m.Value, &ev); err != nil {
		c.log.Warn("malformed event", zap.Error(err))
		return nil // drop; redelivery won't help
	}
	eventID := m.Headers["event_id"]
	if eventID == "" {
		eventID = ev.EventID
	}
	if eventID == "" {
		return errors.New("event without id")
	}

	err := c.idem.Do(ctx, eventID, func(ctx context.Context, _ pgx.Tx) error {
		_, callErr := c.rating.CalculateRating(ctx, &ratingv1.CalculateRatingRequest{
			MatchId:        ev.MatchID,
			TeamAPlayerIds: ev.TeamA,
			TeamBPlayerIds: ev.TeamB,
			TeamAScore:     ev.TeamAScore,
			TeamBScore:     ev.TeamBScore,
		})
		return callErr
	})
	if errors.Is(err, pkgkafka.ErrAlreadyProcessed) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("rating consumer: %w", err)
	}
	return nil
}
