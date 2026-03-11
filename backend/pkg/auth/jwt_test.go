package auth_test

import (
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/auth"
)

const testSecret = "0123456789abcdef0123456789abcdef"

func TestNewIssuer_RejectsBadInputs(t *testing.T) {
	t.Parallel()

	_, err := auth.NewIssuer("short", time.Hour)
	require.Error(t, err)

	_, err = auth.NewIssuer(testSecret, 0)
	require.Error(t, err)

	_, err = auth.NewIssuer(testSecret, -time.Second)
	require.Error(t, err)
}

func TestIssueAndValidate_HappyPath(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)

	token, exp, err := iss.Issue("user-42")
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.Greater(t, exp, time.Now().Unix())

	uid, gotExp, err := iss.Validate(token)
	require.NoError(t, err)
	assert.Equal(t, "user-42", uid)
	assert.Equal(t, exp, gotExp)
}

func TestIssue_RejectsEmptyUserID(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)

	_, _, err = iss.Issue("")
	require.Error(t, err)
}

func TestValidate_RejectsTampered(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)

	token, _, err := iss.Issue("user-1")
	require.NoError(t, err)

	// Flip a byte well inside the signature. JWT signatures end on a base64
	// byte-boundary where the last char encodes 4 padding bits that base64
	// decoding ignores; flipping the very last char does not always invalidate
	// the token. ~5 positions from the end is safely inside real signature bytes.
	idx := len(token) - 5
	tampered := token[:idx] + flipChar(token[idx]) + token[idx+1:]

	_, _, err = iss.Validate(tampered)
	require.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestValidate_RejectsExpired(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Second)
	require.NoError(t, err)

	token, _, err := iss.Issue("user-1")
	require.NoError(t, err)

	time.Sleep(1100 * time.Millisecond)

	_, _, err = iss.Validate(token)
	require.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestValidate_RejectsWrongSecret(t *testing.T) {
	t.Parallel()

	a, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)
	b, err := auth.NewIssuer("ffffffffffffffffffffffffffffffff", time.Hour)
	require.NoError(t, err)

	token, _, err := a.Issue("user-1")
	require.NoError(t, err)

	_, _, err = b.Validate(token)
	require.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestValidate_RejectsNoneAlgorithm(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)

	tok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})
	signed, err := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)

	_, _, err = iss.Validate(signed)
	require.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestValidate_RejectsGarbage(t *testing.T) {
	t.Parallel()

	iss, err := auth.NewIssuer(testSecret, time.Hour)
	require.NoError(t, err)

	_, _, err = iss.Validate("not.a.jwt")
	require.Error(t, err)

	_, _, err = iss.Validate("")
	require.Error(t, err)
}

func flipChar(b byte) string {
	if b == 'A' {
		return "B"
	}
	return "A"
}

// ensure no leaking sensitive info in error.Error()
func TestErrInvalidToken_DoesNotLeak(t *testing.T) {
	t.Parallel()
	assert.False(t, strings.Contains(auth.ErrInvalidToken.Error(), "secret"))
}
