package auth

import "context"

// JWTValidator adapts *Issuer to interceptors.TokenValidator.
type JWTValidator struct {
	Issuer *Issuer
}

// ValidateToken returns the userID or ErrInvalidToken.
func (v JWTValidator) ValidateToken(_ context.Context, token string) (string, error) {
	uid, _, err := v.Issuer.Validate(token)
	return uid, err
}
