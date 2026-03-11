package kafka_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeReader struct {
	mu        sync.Mutex
	messages  []segkafka.Message
	committed []segkafka.Message
	fetchErr  error
	idx       int
}

func (f *fakeReader) FetchMessage(_ context.Context) (segkafka.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fetchErr != nil {
		return segkafka.Message{}, f.fetchErr
	}
	if f.idx >= len(f.messages) {
		return segkafka.Message{}, io.EOF
	}
	m := f.messages[f.idx]
	f.idx++
	return m, nil
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...segkafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, msgs...)
	return nil
}

func (f *fakeReader) Close() error { return nil }

func TestConsumer_Run_HappyPath(t *testing.T) {
	t.Parallel()

	r := &fakeReader{messages: []segkafka.Message{
		{Key: []byte("a"), Value: []byte("v1"), Headers: []segkafka.Header{{Key: "id", Value: []byte("1")}}},
		{Key: []byte("b"), Value: []byte("v2")},
	}}
	c := kafka.NewConsumerFromReader(r)

	var got []string
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx, func(_ context.Context, m kafka.Message) error {
		got = append(got, m.Key)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, got)
	assert.Len(t, r.committed, 2)
}

func TestConsumer_Run_HandlerErrorDoesNotCommit(t *testing.T) {
	t.Parallel()

	r := &fakeReader{messages: []segkafka.Message{
		{Key: []byte("a"), Value: []byte("v1")},
	}}
	c := kafka.NewConsumerFromReader(r)
	err := c.Run(context.Background(), func(_ context.Context, _ kafka.Message) error {
		return errors.New("bad")
	})
	require.NoError(t, err)
	assert.Empty(t, r.committed)
}

func TestConsumer_Run_PropagatesFetchError(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchErr: errors.New("net error")}
	c := kafka.NewConsumerFromReader(r)
	err := c.Run(context.Background(), func(_ context.Context, _ kafka.Message) error { return nil })
	require.Error(t, err)
}
