package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	segkafka "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	ratingkafka "github.com/ilyapanov/hoopmatch/backend/internal/rating/kafka"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeReader struct {
	messages  []segkafka.Message
	committed []segkafka.Message
	idx       int
}

func (f *fakeReader) FetchMessage(_ context.Context) (segkafka.Message, error) {
	if f.idx >= len(f.messages) {
		return segkafka.Message{}, io.EOF
	}
	m := f.messages[f.idx]
	f.idx++
	return m, nil
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...segkafka.Message) error {
	f.committed = append(f.committed, msgs...)
	return nil
}
func (f *fakeReader) Close() error { return nil }

type fakeTx struct{ pgx.Tx }

func (fakeTx) Commit(_ context.Context) error   { return nil }
func (fakeTx) Rollback(_ context.Context) error { return nil }

type fakePool struct{}

func (fakePool) BeginTx(_ context.Context, _ pgx.TxOptions) (pgx.Tx, error) { return fakeTx{}, nil }

type fakeStore struct {
	seen map[string]bool
}

func (s *fakeStore) MarkProcessed(_ context.Context, _ pgx.Tx, _, eventID string) (bool, error) {
	if s.seen[eventID] {
		return false, nil
	}
	if s.seen == nil {
		s.seen = map[string]bool{}
	}
	s.seen[eventID] = true
	return true, nil
}

type fakeRatingSvc struct {
	called int
}

func (f *fakeRatingSvc) CalculateRating(_ context.Context, _ *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error) {
	f.called++
	return &ratingv1.CalculateRatingResponse{}, nil
}

func newCompletedMsg(t *testing.T, id, matchID string) segkafka.Message {
	t.Helper()
	ev := matchkafka.Event{
		EventID: id, Type: matchkafka.EventMatchCompleted, MatchID: matchID,
		TeamA: []string{"a"}, TeamB: []string{"b"},
		TeamAScore: 21, TeamBScore: 19,
	}
	v, _ := json.Marshal(ev)
	return segkafka.Message{
		Value: v,
		Headers: []segkafka.Header{
			{Key: "event_id", Value: []byte(id)},
			{Key: "event_type", Value: []byte(string(matchkafka.EventMatchCompleted))},
		},
	}
}

func newOtherMsg(t *testing.T) segkafka.Message {
	t.Helper()
	ev := matchkafka.Event{Type: matchkafka.EventPlayerJoined}
	v, _ := json.Marshal(ev)
	return segkafka.Message{Value: v, Headers: []segkafka.Header{{Key: "event_type", Value: []byte(string(matchkafka.EventPlayerJoined))}}}
}

func TestConsumer_IgnoresNonCompleted(t *testing.T) {
	t.Parallel()
	rsvc := &fakeRatingSvc{}
	r := &fakeReader{messages: []segkafka.Message{newOtherMsg(t)}}
	c := pkgkafka.NewConsumerFromReader(r)
	idem := pkgkafka.NewIdempotent(fakePool{}, &fakeStore{}, "x")
	cons := ratingkafka.New(c, idem, rsvc, zap.NewNop())
	_ = cons.Run(context.Background())
	assert.Equal(t, 0, rsvc.called)
}

func TestConsumer_ProcessesCompletedOnce(t *testing.T) {
	t.Parallel()
	rsvc := &fakeRatingSvc{}
	r := &fakeReader{messages: []segkafka.Message{
		newCompletedMsg(t, "e1", "m1"),
		newCompletedMsg(t, "e1", "m1"), // duplicate
		newCompletedMsg(t, "e2", "m2"),
	}}
	c := pkgkafka.NewConsumerFromReader(r)
	idem := pkgkafka.NewIdempotent(fakePool{}, &fakeStore{}, "x")
	cons := ratingkafka.New(c, idem, rsvc, zap.NewNop())
	_ = cons.Run(context.Background())
	assert.Equal(t, 2, rsvc.called)
}

func TestConsumer_PropagatesCalcErrorPreventsCommit(t *testing.T) {
	t.Parallel()
	rsvc := errSvc{err: errors.New("nope")}
	r := &fakeReader{messages: []segkafka.Message{newCompletedMsg(t, "e1", "m1")}}
	c := pkgkafka.NewConsumerFromReader(r)
	idem := pkgkafka.NewIdempotent(fakePool{}, &fakeStore{}, "x")
	cons := ratingkafka.New(c, idem, rsvc, zap.NewNop())

	_ = cons.Run(context.Background())
	assert.Empty(t, r.committed, "errored message should not be committed")
}

type errSvc struct{ err error }

func (e errSvc) CalculateRating(_ context.Context, _ *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error) {
	return nil, e.err
}

func TestConsumer_DropsMalformedJSON(t *testing.T) {
	t.Parallel()
	rsvc := &fakeRatingSvc{}
	r := &fakeReader{messages: []segkafka.Message{{
		Value:   []byte("not json"),
		Headers: []segkafka.Header{{Key: "event_type", Value: []byte("match.completed")}},
	}}}
	c := pkgkafka.NewConsumerFromReader(r)
	idem := pkgkafka.NewIdempotent(fakePool{}, &fakeStore{}, "x")
	cons := ratingkafka.New(c, idem, rsvc, zap.NewNop())
	err := cons.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, rsvc.called)
}
