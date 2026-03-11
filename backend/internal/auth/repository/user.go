// Package repository persists auth domain entities.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// User is the persistent representation.
type User struct {
	ID           string
	Email        string
	PasswordHash string
	DisplayName  string
	CreatedAt    time.Time
}

// Errors returned by UserRepo. Service layer maps these to domain errors.
var (
	ErrNotFound      = errors.New("user not found")
	ErrAlreadyExists = errors.New("user already exists")
)

// UserRepo persists User rows.
type UserRepo struct {
	pool *pgxpool.Pool
}

// NewUserRepo constructs a UserRepo over the given pool.
func NewUserRepo(pool *pgxpool.Pool) *UserRepo { return &UserRepo{pool: pool} }

const pgUniqueViolation = "23505"

// Create inserts a new user. Returns ErrAlreadyExists on email uniqueness conflict.
func (r *UserRepo) Create(ctx context.Context, u User) error {
	const q = `INSERT INTO users (id, email, password_hash, display_name) VALUES ($1, $2, $3, $4)`
	_, err := r.pool.Exec(ctx, q, u.ID, u.Email, u.PasswordHash, u.DisplayName)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
			return ErrAlreadyExists
		}
		return fmt.Errorf("user create: %w", err)
	}
	return nil
}

// GetByEmail loads a user by email. Returns ErrNotFound if no row exists.
func (r *UserRepo) GetByEmail(ctx context.Context, email string) (User, error) {
	const q = `SELECT id, email, password_hash, display_name, created_at FROM users WHERE email = $1`
	row := r.pool.QueryRow(ctx, q, email)
	var u User
	if err := row.Scan(&u.ID, &u.Email, &u.PasswordHash, &u.DisplayName, &u.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrNotFound
		}
		return User{}, fmt.Errorf("user get by email: %w", err)
	}
	return u, nil
}

// GetByID loads a user by id. Returns ErrNotFound if absent.
func (r *UserRepo) GetByID(ctx context.Context, id string) (User, error) {
	const q = `SELECT id, email, password_hash, display_name, created_at FROM users WHERE id = $1`
	row := r.pool.QueryRow(ctx, q, id)
	var u User
	if err := row.Scan(&u.ID, &u.Email, &u.PasswordHash, &u.DisplayName, &u.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrNotFound
		}
		return User{}, fmt.Errorf("user get by id: %w", err)
	}
	return u, nil
}
