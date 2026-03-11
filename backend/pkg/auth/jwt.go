// Package auth provides JWT issuance and validation shared across services.
package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// ErrInvalidToken is returned when the token signature, algorithm, or expiry is invalid.
var ErrInvalidToken = errors.New("invalid token")

// Claims is the payload carried inside the JWT.
type Claims struct {
	UserID string `json:"uid"`
	jwt.RegisteredClaims
}

// Issuer signs and validates tokens with a symmetric HMAC-SHA256 secret.
type Issuer struct {
	secret []byte
	ttl    time.Duration
	now    func() time.Time
}

// NewIssuer constructs an Issuer. secret must be at least 16 bytes; ttl must be > 0.
func NewIssuer(secret string, ttl time.Duration) (*Issuer, error) {
	if len(secret) < 16 {
		return nil, errors.New("auth: jwt secret must be at least 16 bytes")
	}
	if ttl <= 0 {
		return nil, errors.New("auth: jwt ttl must be positive")
	}
	return &Issuer{secret: []byte(secret), ttl: ttl, now: time.Now}, nil
}

// Issue returns a signed token plus the unix timestamp of its expiry.
func (i *Issuer) Issue(userID string) (string, int64, error) {
	if userID == "" {
		return "", 0, errors.New("auth: empty user id")
	}
	now := i.now()
	claims := Claims{
		UserID: userID,
		RegisteredClaims: jwt.RegisteredClaims{
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(i.ttl)),
			Issuer:    "hoopmatch",
		},
	}
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := t.SignedString(i.secret)
	if err != nil {
		return "", 0, fmt.Errorf("auth: sign: %w", err)
	}
	return signed, claims.ExpiresAt.Unix(), nil
}

// Validate parses the token and returns the user id and expiry.
// Returns ErrInvalidToken for tampered, expired, or wrongly-signed tokens.
func (i *Issuer) Validate(tokenStr string) (string, int64, error) {
	parsed, err := jwt.ParseWithClaims(tokenStr, &Claims{}, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return i.secret, nil
	})
	if err != nil || !parsed.Valid {
		return "", 0, ErrInvalidToken
	}
	claims, ok := parsed.Claims.(*Claims)
	if !ok || claims.UserID == "" || claims.ExpiresAt == nil {
		return "", 0, ErrInvalidToken
	}
	return claims.UserID, claims.ExpiresAt.Unix(), nil
}
