package kafka_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
)

type fakeTx struct {
	pgx.Tx
	committed bool
	rolled    bool
}

func (t *fakeTx) Commit(_ context.Context) error   { t.committed = true; return nil }
func (t *fakeTx) Rollback(_ context.Context) error { t.rolled = true; return nil }

type fakePool struct {
	tx       *fakeTx
	beginErr error
}

func (f *fakePool) BeginTx(_ context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return f.tx, nil
}

type fakeStore struct {
	fresh bool
	err   error
	calls int
}

func (f *fakeStore) MarkProcessed(_ context.Context, _ pgx.Tx, _, _ string) (bool, error) {
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	return f.fresh, nil
}

func TestIdempotent_DoCommitsOnFresh(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	pool := &fakePool{tx: tx}
	store := &fakeStore{fresh: true}

	helper := kafka.NewIdempotent(pool, store, "rating")
	called := false
	err := helper.Do(context.Background(), "e1", func(_ context.Context, _ pgx.Tx) error {
		called = true
		return nil
	})
	require.NoError(t, err)
	assert.True(t, called)
	assert.True(t, tx.committed)
}

func TestIdempotent_DoSkipsAlreadyProcessed(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	pool := &fakePool{tx: tx}
	store := &fakeStore{fresh: false}

	helper := kafka.NewIdempotent(pool, store, "rating")
	called := false
	err := helper.Do(context.Background(), "e1", func(_ context.Context, _ pgx.Tx) error {
		called = true
		return nil
	})
	assert.ErrorIs(t, err, kafka.ErrAlreadyProcessed)
	assert.False(t, called)
	assert.False(t, tx.committed)
}

func TestIdempotent_DoRequiresEventID(t *testing.T) {
	t.Parallel()

	helper := kafka.NewIdempotent(&fakePool{tx: &fakeTx{}}, &fakeStore{fresh: true}, "x")
	err := helper.Do(context.Background(), "", func(_ context.Context, _ pgx.Tx) error { return nil })
	require.Error(t, err)
}

func TestIdempotent_DoPropagatesBusinessError(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	pool := &fakePool{tx: tx}
	store := &fakeStore{fresh: true}
	helper := kafka.NewIdempotent(pool, store, "x")

	want := errors.New("biz failed")
	err := helper.Do(context.Background(), "e1", func(_ context.Context, _ pgx.Tx) error {
		return want
	})
	assert.ErrorIs(t, err, want)
	assert.False(t, tx.committed)
}
