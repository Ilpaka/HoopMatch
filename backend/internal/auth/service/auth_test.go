package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ilyapanov/hoopmatch/backend/internal/auth/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
)

type fakeHasher struct{}

func (fakeHasher) Hash(p string) (string, error) { return "hash:" + p, nil }
func (fakeHasher) Compare(hash, password string) error {
	if hash != "hash:"+password {
		return errors.New("mismatch")
	}
	return nil
}

func newSvc(t *testing.T) (*service.AuthService, *MockUserStore, *MockTokenIssuer) {
	t.Helper()
	ctrl := gomock.NewController(t)
	users := NewMockUserStore(ctrl)
	tokens := NewMockTokenIssuer(ctrl)
	return service.New(users, tokens, fakeHasher{}), users, tokens
}

func TestRegister_HappyPath(t *testing.T) {
	t.Parallel()
	svc, users, tokens := newSvc(t)

	users.EXPECT().Create(gomock.Any(), gomock.AssignableToTypeOf(repository.User{})).
		DoAndReturn(func(_ context.Context, u repository.User) error {
			assert.Equal(t, "alice@example.com", u.Email)
			assert.Equal(t, "hash:topsecret", u.PasswordHash)
			assert.Equal(t, "Alice", u.DisplayName)
			assert.NotEmpty(t, u.ID)
			return nil
		})
	tokens.EXPECT().Issue(gomock.Any()).Return("jwt", int64(123), nil)

	res, err := svc.Register(context.Background(), service.RegisterInput{
		Email:       "Alice@Example.com",
		Password:    "topsecret",
		DisplayName: "Alice",
	})
	require.NoError(t, err)
	assert.Equal(t, "jwt", res.AccessToken)
	assert.Equal(t, int64(123), res.ExpiresAtUnix)
	assert.NotEmpty(t, res.UserID)
}

func TestRegister_InvalidEmail(t *testing.T) {
	t.Parallel()
	svc, _, _ := newSvc(t)
	_, err := svc.Register(context.Background(), service.RegisterInput{
		Email: "not-an-email", Password: "longpassword", DisplayName: "x",
	})
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestRegister_ShortPassword(t *testing.T) {
	t.Parallel()
	svc, _, _ := newSvc(t)
	_, err := svc.Register(context.Background(), service.RegisterInput{
		Email: "a@a.com", Password: "short", DisplayName: "x",
	})
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestRegister_BlankDisplayName(t *testing.T) {
	t.Parallel()
	svc, _, _ := newSvc(t)
	_, err := svc.Register(context.Background(), service.RegisterInput{
		Email: "a@a.com", Password: "longpassword", DisplayName: " ",
	})
	require.ErrorIs(t, err, errs.ErrInvalidArg)
}

func TestRegister_AlreadyExists(t *testing.T) {
	t.Parallel()
	svc, users, _ := newSvc(t)
	users.EXPECT().Create(gomock.Any(), gomock.Any()).Return(repository.ErrAlreadyExists)

	_, err := svc.Register(context.Background(), service.RegisterInput{
		Email: "a@a.com", Password: "longpassword", DisplayName: "x",
	})
	require.ErrorIs(t, err, errs.ErrAlreadyExists)
}

func TestLogin_HappyPath(t *testing.T) {
	t.Parallel()
	svc, users, tokens := newSvc(t)
	users.EXPECT().GetByEmail(gomock.Any(), "a@a.com").
		Return(repository.User{ID: "u1", PasswordHash: "hash:topsecret"}, nil)
	tokens.EXPECT().Issue("u1").Return("t", int64(1), nil)

	res, err := svc.Login(context.Background(), "A@A.com", "topsecret")
	require.NoError(t, err)
	assert.Equal(t, "u1", res.UserID)
	assert.Equal(t, "t", res.AccessToken)
}

func TestLogin_WrongPassword(t *testing.T) {
	t.Parallel()
	svc, users, _ := newSvc(t)
	users.EXPECT().GetByEmail(gomock.Any(), "a@a.com").
		Return(repository.User{ID: "u1", PasswordHash: "hash:correct"}, nil)
	_, err := svc.Login(context.Background(), "a@a.com", "wrong")
	require.ErrorIs(t, err, errs.ErrUnauthenticated)
}

func TestLogin_UserNotFound(t *testing.T) {
	t.Parallel()
	svc, users, _ := newSvc(t)
	users.EXPECT().GetByEmail(gomock.Any(), "a@a.com").Return(repository.User{}, repository.ErrNotFound)
	_, err := svc.Login(context.Background(), "a@a.com", "anything")
	require.ErrorIs(t, err, errs.ErrUnauthenticated)
}

func TestValidateToken(t *testing.T) {
	t.Parallel()
	svc, _, tokens := newSvc(t)

	tokens.EXPECT().Validate("good").Return("u1", int64(99), nil)
	uid, exp, ok := svc.ValidateToken(context.Background(), "good")
	require.True(t, ok)
	assert.Equal(t, "u1", uid)
	assert.Equal(t, int64(99), exp)

	tokens.EXPECT().Validate("bad").Return("", int64(0), errors.New("x"))
	_, _, ok = svc.ValidateToken(context.Background(), "bad")
	assert.False(t, ok)
}

func TestValidateForInterceptor(t *testing.T) {
	t.Parallel()
	svc, _, tokens := newSvc(t)
	tokens.EXPECT().Validate("t").Return("u9", int64(1), nil)
	uid, err := svc.ValidateForInterceptor(context.Background(), "t")
	require.NoError(t, err)
	assert.Equal(t, "u9", uid)
}
