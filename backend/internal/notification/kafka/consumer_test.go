package kafka_test

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
	notifkafka "github.com/ilyapanov/hoopmatch/backend/internal/notification/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeReader struct {
	msgs []segkafka.Message
	idx  int
}

func (r *fakeReader) FetchMessage(_ context.Context) (segkafka.Message, error) {
	if r.idx >= len(r.msgs) {
		return segkafka.Message{}, io.EOF
	}
	m := r.msgs[r.idx]
	r.idx++
	return m, nil
}
func (r *fakeReader) CommitMessages(_ context.Context, _ ...segkafka.Message) error { return nil }
func (r *fakeReader) Close() error                                                  { return nil }

func msg(t *testing.T, et matchkafka.EventType, ev matchkafka.Event) segkafka.Message {
	t.Helper()
	v, _ := json.Marshal(ev)
	return segkafka.Message{
		Value:   v,
		Headers: []segkafka.Header{{Key: "event_type", Value: []byte(string(et))}},
	}
}

func TestNotifConsumer_RoutesEvents(t *testing.T) {
	t.Parallel()
	h := hub.New(16)
	svc := service.New(h)
	subA, cancelA := h.Subscribe("a")
	defer cancelA()
	subB, cancelB := h.Subscribe("b")
	defer cancelB()

	cons := pkgkafka.NewConsumerFromReader(&fakeReader{msgs: []segkafka.Message{
		msg(t, matchkafka.EventMatchStarted, matchkafka.Event{MatchID: "m", TeamA: []string{"a"}, TeamB: []string{"b"}}),
		msg(t, matchkafka.EventResultSubmitted, matchkafka.Event{MatchID: "m", ActorUserID: "a", TeamA: []string{"a"}, TeamB: []string{"b"}}),
		msg(t, matchkafka.EventMatchCompleted, matchkafka.Event{MatchID: "m", TeamA: []string{"a"}, TeamB: []string{"b"}}),
	}})
	nc := notifkafka.New(cons, svc, zap.NewNop())
	require.NoError(t, nc.Run(context.Background()))

	a := drain(subA.Events, 2)
	b := drain(subB.Events, 3)
	assert.Len(t, a, 2) // started + completed
	assert.Len(t, b, 3) // started + result submitted + completed
}

func TestNotifConsumer_IgnoresMalformed(t *testing.T) {
	t.Parallel()
	h := hub.New(16)
	svc := service.New(h)
	sub, cancel := h.Subscribe("u")
	defer cancel()

	cons := pkgkafka.NewConsumerFromReader(&fakeReader{msgs: []segkafka.Message{{
		Value:   []byte("not json"),
		Headers: []segkafka.Header{{Key: "event_type", Value: []byte("match.started")}},
	}}})
	nc := notifkafka.New(cons, svc, zap.NewNop())
	require.NoError(t, nc.Run(context.Background()))
	assert.Empty(t, drain(sub.Events, 1))
}

func drain(ch <-chan *notificationv1.Notification, expected int) []*notificationv1.Notification {
	out := []*notificationv1.Notification{}
	deadline := time.After(500 * time.Millisecond)
	for len(out) < expected {
		select {
		case m := <-ch:
			out = append(out, m)
		case <-deadline:
			return out
		}
	}
	return out
}
