// Package service holds Auth business logic.
package service

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"

	"github.com/ilyapanov/hoopmatch/backend/internal/auth/repository"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

const minPasswordLen = 8

//go:generate mockgen -destination=mocks_test.go -package=service_test -source=auth.go

// UserStore abstracts repository.UserRepo for the service.
type UserStore interface {
	Create(ctx context.Context, u repository.User) error
	GetByEmail(ctx context.Context, email string) (repository.User, error)
	GetByID(ctx context.Context, id string) (repository.User, error)
}

// TokenIssuer signs and validates JWT tokens.
type TokenIssuer interface {
	Issue(userID string) (string, int64, error)
	Validate(token string) (string, int64, error)
}

// Hasher hashes and compares passwords. The default uses bcrypt.
type Hasher interface {
	Hash(password string) (string, error)
	Compare(hash, password string) error
}

// AuthService implements registration, login and token validation.
type AuthService struct {
	users  UserStore
	tokens TokenIssuer
	hasher Hasher
}

// New builds an AuthService. If hasher is nil, the default bcrypt hasher is used.
func New(users UserStore, tokens TokenIssuer, hasher Hasher) *AuthService {
	if hasher == nil {
		hasher = bcryptHasher{}
	}
	return &AuthService{users: users, tokens: tokens, hasher: hasher}
}

// RegisterInput is the DTO consumed by Register.
type RegisterInput struct {
	Email       string
	Password    string
	DisplayName string
}

// AuthResult is returned by Register and Login.
type AuthResult struct {
	UserID        string
	AccessToken   string
	ExpiresAtUnix int64
}

// Register creates a new user and immediately issues an access token.
func (s *AuthService) Register(ctx context.Context, in RegisterInput) (AuthResult, error) {
	email := strings.ToLower(strings.TrimSpace(in.Email))
	if _, err := mail.ParseAddress(email); err != nil {
		return AuthResult{}, fmt.Errorf("%w: invalid email", errs.ErrInvalidArg)
	}
	if len(in.Password) < minPasswordLen {
		return AuthResult{}, fmt.Errorf("%w: password must be at least %d chars", errs.ErrInvalidArg, minPasswordLen)
	}
	if strings.TrimSpace(in.DisplayName) == "" {
		return AuthResult{}, fmt.Errorf("%w: display_name required", errs.ErrInvalidArg)
	}

	hash, err := s.hasher.Hash(in.Password)
	if err != nil {
		return AuthResult{}, err
	}
	u := repository.User{
		ID:           uuid.NewString(),
		Email:        email,
		PasswordHash: hash,
		DisplayName:  strings.TrimSpace(in.DisplayName),
	}
	if err := s.users.Create(ctx, u); err != nil {
		if errors.Is(err, repository.ErrAlreadyExists) {
			return AuthResult{}, fmt.Errorf("%w: email already registered", errs.ErrAlreadyExists)
		}
		return AuthResult{}, err
	}

	token, exp, err := s.tokens.Issue(u.ID)
	if err != nil {
		return AuthResult{}, err
	}
	return AuthResult{UserID: u.ID, AccessToken: token, ExpiresAtUnix: exp}, nil
}

// Login verifies the password and returns a fresh access token.
// Errors are deliberately generic to avoid user-enumeration.
func (s *AuthService) Login(ctx context.Context, email, password string) (AuthResult, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	u, err := s.users.GetByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return AuthResult{}, fmt.Errorf("%w: invalid credentials", errs.ErrUnauthenticated)
		}
		return AuthResult{}, err
	}
	if err := s.hasher.Compare(u.PasswordHash, password); err != nil {
		return AuthResult{}, fmt.Errorf("%w: invalid credentials", errs.ErrUnauthenticated)
	}
	token, exp, err := s.tokens.Issue(u.ID)
	if err != nil {
		return AuthResult{}, err
	}
	return AuthResult{UserID: u.ID, AccessToken: token, ExpiresAtUnix: exp}, nil
}

// ValidateToken returns (userID, expiresAtUnix, valid).
func (s *AuthService) ValidateToken(_ context.Context, token string) (string, int64, bool) {
	uid, exp, err := s.tokens.Validate(token)
	if err != nil {
		return "", 0, false
	}
	return uid, exp, true
}

// ValidateForInterceptor adapts the service to the auth interceptor's TokenValidator.
func (s *AuthService) ValidateForInterceptor(_ context.Context, token string) (string, error) {
	uid, _, err := s.tokens.Validate(token)
	return uid, err
}

// --- default bcrypt hasher ---

type bcryptHasher struct{}

func (bcryptHasher) Hash(password string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (bcryptHasher) Compare(hash, password string) error {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password))
}
