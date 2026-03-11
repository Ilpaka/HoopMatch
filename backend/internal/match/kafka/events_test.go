package kafka_test

import (
	"context"
	"encoding/json"
	"testing"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeWriter struct{ written []segkafka.Message }

func (f *fakeWriter) WriteMessages(_ context.Context, msgs ...segkafka.Message) error {
	f.written = append(f.written, msgs...)
	return nil
}
func (f *fakeWriter) Close() error { return nil }

func TestPublisher_FillsEventIDAndTimestamp(t *testing.T) {
	t.Parallel()

	w := &fakeWriter{}
	prod := pkgkafka.NewProducerFromWriter(w, matchkafka.Topic)
	pub := matchkafka.NewPublisherFromProducer(prod)

	err := pub.Publish(context.Background(), matchkafka.Event{
		Type:    matchkafka.EventMatchCreated,
		MatchID: "m1",
	})
	require.NoError(t, err)

	require.Len(t, w.written, 1)
	msg := w.written[0]
	var got matchkafka.Event
	require.NoError(t, json.Unmarshal(msg.Value, &got))
	assert.Equal(t, matchkafka.EventMatchCreated, got.Type)
	assert.Equal(t, "m1", got.MatchID)
	assert.NotEmpty(t, got.EventID)
	assert.NotZero(t, got.EmittedAtUnix)

	hdr := map[string]string{}
	for _, h := range msg.Headers {
		hdr[h.Key] = string(h.Value)
	}
	assert.Equal(t, "match.created", hdr["event_type"])
	assert.Equal(t, got.EventID, hdr["event_id"])
}

func TestNoopPublisher(t *testing.T) {
	t.Parallel()
	require.NoError(t, matchkafka.Noop{}.Publish(context.Background(), matchkafka.Event{}))
}
