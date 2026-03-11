package kafka

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ProcessedEventStore tracks which event IDs the current consumer group has handled.
// Implementations must be safe to use from multiple goroutines.
type ProcessedEventStore interface {
	// MarkProcessed inserts the event_id atomically with the business write.
	// It returns true if this is the first time we see the event_id, false otherwise.
	MarkProcessed(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error)
}

// ErrAlreadyProcessed is returned by Idempotent.Do when the event was processed before.
var ErrAlreadyProcessed = errors.New("kafka: event already processed")

// PgPool is the minimal *pgxpool.Pool subset needed by Idempotent.
type PgPool interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// Idempotent wraps a business operation in a transaction together with a
// "mark processed" insert so the operation runs exactly once per event id.
type Idempotent struct {
	pool     PgPool
	store    ProcessedEventStore
	consumer string
}

// NewIdempotent constructs an Idempotent helper.
// consumer is a stable label (e.g. "rating-service") that namespaces the dedup table.
func NewIdempotent(pool PgPool, store ProcessedEventStore, consumer string) *Idempotent {
	return &Idempotent{pool: pool, store: store, consumer: consumer}
}

// Do runs fn inside a transaction. If the event_id was already processed, fn is skipped
// and ErrAlreadyProcessed is returned.
func (i *Idempotent) Do(ctx context.Context, eventID string, fn func(ctx context.Context, tx pgx.Tx) error) error {
	if eventID == "" {
		return errors.New("kafka: empty event id")
	}
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	fresh, err := i.store.MarkProcessed(ctx, tx, i.consumer, eventID)
	if err != nil {
		return err
	}
	if !fresh {
		return ErrAlreadyProcessed
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
