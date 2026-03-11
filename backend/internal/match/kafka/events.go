// Package kafka publishes match domain events.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

// EventType enumerates events emitted by the match service.
type EventType string

const (
	EventMatchCreated    EventType = "match.created"
	EventPlayerJoined    EventType = "match.player_joined"
	EventMatchStarted    EventType = "match.started"
	EventResultSubmitted EventType = "match.result_submitted"
	EventMatchCompleted  EventType = "match.completed"
	EventMatchCancelled  EventType = "match.cancelled"
)

// Topic is the Kafka topic used for match events.
const Topic = "hoopmatch.match.events"

// Event is the JSON payload published to Kafka.
type Event struct {
	EventID       string    `json:"event_id"`
	Type          EventType `json:"type"`
	MatchID       string    `json:"match_id"`
	ActorUserID   string    `json:"actor_user_id,omitempty"`
	TeamA         []string  `json:"team_a,omitempty"`
	TeamB         []string  `json:"team_b,omitempty"`
	TeamAScore    int32     `json:"team_a_score,omitempty"`
	TeamBScore    int32     `json:"team_b_score,omitempty"`
	EmittedAtUnix int64     `json:"emitted_at_unix"`
}

// Publisher abstracts Kafka publication for testability.
type Publisher interface {
	Publish(ctx context.Context, ev Event) error
}

// ProducerPublisher publishes events via pkg/kafka.Producer.
type ProducerPublisher struct {
	producer *pkgkafka.Producer
}

// NewPublisher constructs a ProducerPublisher backed by brokers.
func NewPublisher(brokers []string) *ProducerPublisher {
	return &ProducerPublisher{producer: pkgkafka.NewProducer(brokers, Topic)}
}

// NewPublisherFromProducer is exposed for tests.
func NewPublisherFromProducer(p *pkgkafka.Producer) *ProducerPublisher {
	return &ProducerPublisher{producer: p}
}

// Close releases the underlying producer.
func (k *ProducerPublisher) Close() error { return k.producer.Close() }

// Publish emits a match event to Kafka.
func (k *ProducerPublisher) Publish(ctx context.Context, ev Event) error {
	if ev.EventID == "" {
		ev.EventID = uuid.NewString()
	}
	if ev.EmittedAtUnix == 0 {
		ev.EmittedAtUnix = time.Now().Unix()
	}
	value, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("match event marshal: %w", err)
	}
	return k.producer.Publish(ctx, pkgkafka.Message{
		Key:   ev.MatchID,
		Value: value,
		Headers: map[string]string{
			"event_id":   ev.EventID,
			"event_type": string(ev.Type),
		},
	})
}

// Noop is a Publisher that discards events (useful in tests).
type Noop struct{}

// Publish always returns nil.
func (Noop) Publish(_ context.Context, _ Event) error { return nil }
