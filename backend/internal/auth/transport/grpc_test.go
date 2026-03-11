package transport_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/transport"
	"github.com/ilyapanov/hoopmatch/backend/pkg/auth"
	"github.com/ilyapanov/hoopmatch/backend/pkg/testutil"
)

// in-memory user store implementing service.UserStore
type memStore struct {
	mu    sync.Mutex
	users map[string]repository.User // email -> user
}

func newMemStore() *memStore { return &memStore{users: map[string]repository.User{}} }

func (m *memStore) Create(_ context.Context, u repository.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.users[u.Email]; ok {
		return repository.ErrAlreadyExists
	}
	m.users[u.Email] = u
	return nil
}

func (m *memStore) GetByEmail(_ context.Context, email string) (repository.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[email]
	if !ok {
		return repository.User{}, repository.ErrNotFound
	}
	return u, nil
}

func (m *memStore) GetByID(_ context.Context, id string) (repository.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range m.users {
		if u.ID == id {
			return u, nil
		}
	}
	return repository.User{}, repository.ErrNotFound
}

func bootstrap(t *testing.T) authv1.AuthServiceClient {
	t.Helper()

	iss, err := auth.NewIssuer("0123456789abcdef0123456789abcdef", time.Hour)
	require.NoError(t, err)
	svc := service.New(newMemStore(), iss, nil)

	bs := testutil.NewBufServer()
	authv1.RegisterAuthServiceServer(bs.Server, transport.NewServer(svc))
	bs.Start(t)
	return authv1.NewAuthServiceClient(bs.Dial(t))
}

func TestRegisterAndLogin(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)

	regResp, err := c.Register(context.Background(), &authv1.RegisterRequest{
		Email: "Bob@example.com", Password: "longpassword", DisplayName: "Bob",
	})
	require.NoError(t, err)
	assert.NotEmpty(t, regResp.GetUserId())
	assert.NotEmpty(t, regResp.GetAccessToken())

	loginResp, err := c.Login(context.Background(), &authv1.LoginRequest{
		Email: "bob@example.com", Password: "longpassword",
	})
	require.NoError(t, err)
	assert.Equal(t, regResp.GetUserId(), loginResp.GetUserId())
}

func TestRegister_DuplicateEmailIsAlreadyExists(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)

	first := &authv1.RegisterRequest{Email: "c@c.com", Password: "longpassword", DisplayName: "C"}
	_, err := c.Register(context.Background(), first)
	require.NoError(t, err)

	_, err = c.Register(context.Background(), first)
	require.Error(t, err)
	assert.Equal(t, codes.AlreadyExists, status.Code(err))
}

func TestLogin_WrongPasswordIsUnauthenticated(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)

	_, err := c.Register(context.Background(), &authv1.RegisterRequest{
		Email: "d@d.com", Password: "longpassword", DisplayName: "D",
	})
	require.NoError(t, err)

	_, err = c.Login(context.Background(), &authv1.LoginRequest{Email: "d@d.com", Password: "wrong"})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestRegister_InvalidEmailIsInvalidArgument(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)
	_, err := c.Register(context.Background(), &authv1.RegisterRequest{
		Email: "bad", Password: "longpassword", DisplayName: "x",
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestValidateToken_RoundTrip(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)

	reg, err := c.Register(context.Background(), &authv1.RegisterRequest{
		Email: "v@v.com", Password: "longpassword", DisplayName: "V",
	})
	require.NoError(t, err)

	resp, err := c.ValidateToken(context.Background(), &authv1.ValidateTokenRequest{
		AccessToken: reg.GetAccessToken(),
	})
	require.NoError(t, err)
	assert.True(t, resp.GetValid())
	assert.Equal(t, reg.GetUserId(), resp.GetUserId())
}

func TestValidateToken_GarbageReturnsInvalid(t *testing.T) {
	t.Parallel()
	c := bootstrap(t)
	resp, err := c.ValidateToken(context.Background(), &authv1.ValidateTokenRequest{AccessToken: "junk"})
	require.NoError(t, err)
	assert.False(t, resp.GetValid())
}
