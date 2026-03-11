// Package repository persists rating entities.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PlayerRating is the persisted rating row.
type PlayerRating struct {
	UserID      string
	Rating      int
	GamesPlayed int
	Wins        int
	Losses      int
	UpdatedAt   time.Time
}

// Repo persists ratings.
type Repo struct {
	pool *pgxpool.Pool
}

// New constructs a Repo.
func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// GetOrInit loads a rating row, creating one with defaults if needed.
func (r *Repo) GetOrInit(ctx context.Context, userID string) (PlayerRating, error) {
	const q = `
INSERT INTO player_ratings (user_id) VALUES ($1)
ON CONFLICT (user_id) DO UPDATE SET user_id = EXCLUDED.user_id
RETURNING user_id, rating, games_played, wins, losses, updated_at`
	row := r.pool.QueryRow(ctx, q, userID)
	var p PlayerRating
	if err := row.Scan(&p.UserID, &p.Rating, &p.GamesPlayed, &p.Wins, &p.Losses, &p.UpdatedAt); err != nil {
		return PlayerRating{}, fmt.Errorf("rating get-or-init: %w", err)
	}
	return p, nil
}

// UpdateAndLogTx updates a single user inside the supplied transaction.
// won=true increments wins, won=false increments losses, draws never call this.
func (r *Repo) UpdateAndLogTx(ctx context.Context, tx pgx.Tx, matchID, userID string, oldRating, newRating int, won bool) error {
	winsInc, lossInc := 0, 0
	if won {
		winsInc = 1
	} else {
		lossInc = 1
	}
	const upd = `
UPDATE player_ratings
SET rating = $1,
    games_played = games_played + 1,
    wins   = wins   + $2,
    losses = losses + $3,
    updated_at = NOW()
WHERE user_id = $4`
	if _, err := tx.Exec(ctx, upd, newRating, winsInc, lossInc, userID); err != nil {
		return fmt.Errorf("rating update: %w", err)
	}
	const ins = `INSERT INTO rating_history (match_id, user_id, old_rating, new_rating, delta) VALUES ($1,$2,$3,$4,$5)`
	if _, err := tx.Exec(ctx, ins, matchID, userID, oldRating, newRating, newRating-oldRating); err != nil {
		return fmt.Errorf("rating history insert: %w", err)
	}
	return nil
}

// TopN returns the top-rated players, descending by rating.
func (r *Repo) TopN(ctx context.Context, n int) ([]PlayerRating, error) {
	if n <= 0 || n > 100 {
		n = 10
	}
	const q = `SELECT user_id, rating, games_played, wins, losses, updated_at
               FROM player_ratings ORDER BY rating DESC LIMIT $1`
	rows, err := r.pool.Query(ctx, q, n)
	if err != nil {
		return nil, fmt.Errorf("top n: %w", err)
	}
	defer rows.Close()

	out := make([]PlayerRating, 0, n)
	for rows.Next() {
		var p PlayerRating
		if err := rows.Scan(&p.UserID, &p.Rating, &p.GamesPlayed, &p.Wins, &p.Losses, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MarkProcessed implements pkg/kafka.ProcessedEventStore.
func (r *Repo) MarkProcessed(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error) {
	const q = `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`
	tag, err := tx.Exec(ctx, q, consumer, eventID)
	if err != nil {
		return false, fmt.Errorf("mark processed: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ErrNotFound is returned when a user has no rating row yet.
var ErrNotFound = errors.New("player rating not found")
