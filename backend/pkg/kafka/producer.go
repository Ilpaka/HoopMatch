// Package kafka wraps segmentio/kafka-go with simple producer/consumer/dedup helpers.
package kafka

import (
	"context"
	"errors"
	"time"

	"github.com/segmentio/kafka-go"
)

// Message is the wire format used by HoopMatch events.
type Message struct {
	Key     string
	Value   []byte
	Headers map[string]string
}

// Writer is the minimal subset of *kafka.Writer used by Producer (enables mocking).
type Writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Producer sends messages to a single topic.
type Producer struct {
	w     Writer
	topic string
}

// NewProducer creates a producer for the supplied topic.
func NewProducer(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
		BatchTimeout: 50 * time.Millisecond,
	}
	return &Producer{w: w, topic: topic}
}

// NewProducerFromWriter is exposed for tests.
func NewProducerFromWriter(w Writer, topic string) *Producer {
	return &Producer{w: w, topic: topic}
}

// Topic returns the configured topic.
func (p *Producer) Topic() string { return p.topic }

// Publish writes a single message.
func (p *Producer) Publish(ctx context.Context, m Message) error {
	if len(m.Value) == 0 {
		return errors.New("kafka: empty value")
	}
	headers := make([]kafka.Header, 0, len(m.Headers))
	for k, v := range m.Headers {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return p.w.WriteMessages(ctx, kafka.Message{
		Key:     []byte(m.Key),
		Value:   m.Value,
		Headers: headers,
	})
}

// Close releases producer resources.
func (p *Producer) Close() error { return p.w.Close() }
