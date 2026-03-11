// Package repository persists Match aggregates.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Match is the persistent representation.
type Match struct {
	ID                string
	CreatorID         string
	Format            int32
	Status            int32
	TeamA             []string
	TeamB             []string
	TeamAScore        int32
	TeamBScore        int32
	SubmittedByUserID string
	CreatedAt         time.Time
	CompletedAt       *time.Time
}

// ErrNotFound is returned when no row matches the query.
var ErrNotFound = errors.New("match not found")

// MatchRepo persists Match rows.
type MatchRepo struct {
	pool *pgxpool.Pool
}

// NewMatchRepo constructs a MatchRepo.
func NewMatchRepo(pool *pgxpool.Pool) *MatchRepo { return &MatchRepo{pool: pool} }

// Create inserts a new match.
func (r *MatchRepo) Create(ctx context.Context, m Match) error {
	const q = `
INSERT INTO matches (id, creator_id, format, status, team_a_player_ids, team_b_player_ids)
VALUES ($1, $2, $3, $4, $5, $6)`
	_, err := r.pool.Exec(ctx, q, m.ID, m.CreatorID, m.Format, m.Status, m.TeamA, m.TeamB)
	if err != nil {
		return fmt.Errorf("match create: %w", err)
	}
	return nil
}

// GetByID loads a match by id.
func (r *MatchRepo) GetByID(ctx context.Context, id string) (Match, error) {
	const q = `
SELECT id, creator_id, format, status, team_a_player_ids, team_b_player_ids,
       team_a_score, team_b_score, COALESCE(submitted_by_user_id::TEXT, ''),
       created_at, completed_at
FROM matches WHERE id = $1`
	row := r.pool.QueryRow(ctx, q, id)
	var m Match
	if err := row.Scan(
		&m.ID, &m.CreatorID, &m.Format, &m.Status,
		&m.TeamA, &m.TeamB, &m.TeamAScore, &m.TeamBScore,
		&m.SubmittedByUserID, &m.CreatedAt, &m.CompletedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Match{}, ErrNotFound
		}
		return Match{}, fmt.Errorf("match get: %w", err)
	}
	return m, nil
}

// UpdateStatus changes the status of a match.
func (r *MatchRepo) UpdateStatus(ctx context.Context, id string, status int32) error {
	const q = `UPDATE matches SET status = $1 WHERE id = $2`
	tag, err := r.pool.Exec(ctx, q, status, id)
	if err != nil {
		return fmt.Errorf("update status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// AddPlayer appends a player to a team and updates status optionally.
// team must be 1 (A) or 2 (B).
func (r *MatchRepo) AddPlayer(ctx context.Context, matchID, userID string, team int32) error {
	col := "team_a_player_ids"
	if team == 2 {
		col = "team_b_player_ids"
	}
	q := fmt.Sprintf(`
UPDATE matches
SET %[1]s = array_append(%[1]s, $1)
WHERE id = $2
  AND NOT ($1::uuid = ANY(team_a_player_ids))
  AND NOT ($1::uuid = ANY(team_b_player_ids))`, col)
	tag, err := r.pool.Exec(ctx, q, userID, matchID)
	if err != nil {
		return fmt.Errorf("add player: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SaveResult records a submitted result and moves the match to status.
func (r *MatchRepo) SaveResult(ctx context.Context, id string, scoreA, scoreB int32, submittedBy string, status int32) error {
	const q = `
UPDATE matches
SET team_a_score = $1, team_b_score = $2, submitted_by_user_id = $3, status = $4
WHERE id = $5`
	tag, err := r.pool.Exec(ctx, q, scoreA, scoreB, submittedBy, status, id)
	if err != nil {
		return fmt.Errorf("save result: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Complete marks a match as completed (status=4, completed_at=NOW()).
func (r *MatchRepo) Complete(ctx context.Context, id string) error {
	const q = `UPDATE matches SET status = 4, completed_at = NOW() WHERE id = $1`
	tag, err := r.pool.Exec(ctx, q, id)
	if err != nil {
		return fmt.Errorf("complete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ListByUser returns matches where the user is creator or a team member, newest first.
func (r *MatchRepo) ListByUser(ctx context.Context, userID string, statusFilter int32, limit int) ([]Match, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	q := `
SELECT id, creator_id, format, status, team_a_player_ids, team_b_player_ids,
       team_a_score, team_b_score, COALESCE(submitted_by_user_id::TEXT, ''),
       created_at, completed_at
FROM matches
WHERE (creator_id = $1
       OR $1::uuid = ANY(team_a_player_ids)
       OR $1::uuid = ANY(team_b_player_ids))`
	args := []any{userID}
	if statusFilter > 0 {
		q += ` AND status = $2`
		args = append(args, statusFilter)
		q += fmt.Sprintf(` ORDER BY created_at DESC LIMIT %d`, limit)
	} else {
		q += fmt.Sprintf(` ORDER BY created_at DESC LIMIT %d`, limit)
	}
	rows, err := r.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}
	defer rows.Close()

	out := make([]Match, 0, limit)
	for rows.Next() {
		var m Match
		if err := rows.Scan(
			&m.ID, &m.CreatorID, &m.Format, &m.Status,
			&m.TeamA, &m.TeamB, &m.TeamAScore, &m.TeamBScore,
			&m.SubmittedByUserID, &m.CreatedAt, &m.CompletedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
