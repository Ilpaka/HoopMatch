package kafka

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/segmentio/kafka-go"
)

// Reader is the minimal subset of *kafka.Reader the consumer uses (mockable).
type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// ConsumerConfig configures the consumer.
type ConsumerConfig struct {
	Brokers  []string
	Topic    string
	GroupID  string
	MinBytes int
	MaxBytes int
}

// Consumer wraps a kafka-go Reader and dispatches messages to a Handler.
type Consumer struct {
	r Reader
}

// Handler processes a single message; if it returns an error the message will
// not be committed and the consumer will redeliver it.
type Handler func(ctx context.Context, m Message) error

// NewConsumer builds a Consumer for the supplied configuration.
func NewConsumer(cfg ConsumerConfig) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       max1(cfg.MinBytes, 1),
		MaxBytes:       max1(cfg.MaxBytes, 10e6),
		CommitInterval: 0, // explicit commits after handler success
		MaxWait:        500 * time.Millisecond,
	})
	return &Consumer{r: r}
}

// NewConsumerFromReader is exposed for tests.
func NewConsumerFromReader(r Reader) *Consumer { return &Consumer{r: r} }

// Close releases consumer resources.
func (c *Consumer) Close() error { return c.r.Close() }

// Run consumes messages until ctx is cancelled or the reader returns io.EOF.
// On handler error the message is not committed (at-least-once delivery).
func (c *Consumer) Run(ctx context.Context, h Handler) error {
	for {
		m, err := c.r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		headers := make(map[string]string, len(m.Headers))
		for _, hd := range m.Headers {
			headers[hd.Key] = string(hd.Value)
		}
		msg := Message{Key: string(m.Key), Value: m.Value, Headers: headers}
		if err := h(ctx, msg); err != nil {
			// do not commit — message will be re-delivered after rebalance/restart
			continue
		}
		if err := c.r.CommitMessages(ctx, m); err != nil {
			return err
		}
	}
}

func max1(v, d int) int {
	if v <= 0 {
		return d
	}
	return v
}
