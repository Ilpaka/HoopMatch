package kafka_test

import (
	"context"
	"errors"
	"testing"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeWriter struct {
	written []segkafka.Message
	err     error
	closed  bool
}

func (f *fakeWriter) WriteMessages(_ context.Context, msgs ...segkafka.Message) error {
	if f.err != nil {
		return f.err
	}
	f.written = append(f.written, msgs...)
	return nil
}

func (f *fakeWriter) Close() error { f.closed = true; return nil }

func TestProducer_Publish(t *testing.T) {
	t.Parallel()

	w := &fakeWriter{}
	p := kafka.NewProducerFromWriter(w, "test")

	require.NoError(t, p.Publish(context.Background(), kafka.Message{
		Key:   "k",
		Value: []byte("v"),
		Headers: map[string]string{
			"event_id": "e1",
		},
	}))

	require.Len(t, w.written, 1)
	assert.Equal(t, []byte("k"), w.written[0].Key)
	assert.Equal(t, []byte("v"), w.written[0].Value)
	require.Len(t, w.written[0].Headers, 1)
	assert.Equal(t, "event_id", w.written[0].Headers[0].Key)
}

func TestProducer_PublishEmptyValue(t *testing.T) {
	t.Parallel()
	p := kafka.NewProducerFromWriter(&fakeWriter{}, "test")
	require.Error(t, p.Publish(context.Background(), kafka.Message{Key: "k"}))
}

func TestProducer_PropagatesWriterError(t *testing.T) {
	t.Parallel()
	want := errors.New("write fail")
	p := kafka.NewProducerFromWriter(&fakeWriter{err: want}, "t")
	err := p.Publish(context.Background(), kafka.Message{Value: []byte("x")})
	assert.ErrorIs(t, err, want)
}

func TestProducer_TopicAndClose(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{}
	p := kafka.NewProducerFromWriter(w, "events")
	assert.Equal(t, "events", p.Topic())
	require.NoError(t, p.Close())
	assert.True(t, w.closed)
}
