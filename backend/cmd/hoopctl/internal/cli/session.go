package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
)

// addrs holds the per-service gRPC endpoints used by a Session.
type addrs struct {
	auth, match, rating, notif string
}

// Session owns gRPC connections and the in-memory access token used by the shell.
type Session struct {
	addr  addrs
	store TokenStore

	conns []*grpc.ClientConn

	auth   authv1.AuthServiceClient
	match  matchv1.MatchServiceClient
	live   matchv1.MatchLiveServiceClient
	rating ratingv1.RatingServiceClient
	notif  notificationv1.NotificationServiceClient

	token  string
	userID string
}

// NewSession constructs a Session. Tokens are read from store; if empty, the
// shell starts as a guest.
func NewSession(authAddr, matchAddr, ratingAddr, notifAddr, tokenPath string) (*Session, error) {
	store := TokenStore{Path: tokenPath}
	tok, err := store.Read()
	if err != nil {
		return nil, fmt.Errorf("read token: %w", err)
	}
	return &Session{
		addr:  addrs{auth: authAddr, match: matchAddr, rating: ratingAddr, notif: notifAddr},
		store: store,
		token: tok,
	}, nil
}

// Close closes all open gRPC client connections.
func (s *Session) Close() {
	for _, c := range s.conns {
		_ = c.Close()
	}
}

// HasToken reports whether the session is authenticated.
func (s *Session) HasToken() bool { return s.token != "" }

// UserID returns the cached subject id (empty if not logged in).
func (s *Session) UserID() string { return s.userID }

// Persona returns a short label for the prompt.
func (s *Session) Persona() string {
	if !s.HasToken() {
		return "guest"
	}
	if s.userID != "" {
		short := s.userID
		if i := strings.IndexByte(short, '-'); i > 0 {
			short = short[:i]
		}
		return "user:" + short
	}
	return "user"
}

// SetToken stores the token both in-memory and on disk.
func (s *Session) SetToken(tok, userID string) error {
	s.token = tok
	s.userID = userID
	return s.store.Write(tok)
}

// Logout clears the token from memory and disk.
func (s *Session) Logout() error {
	s.token = ""
	s.userID = ""
	return s.store.Clear()
}

// AuthCtx returns ctx augmented with the bearer token metadata.
func (s *Session) AuthCtx(ctx context.Context) (context.Context, error) {
	if !s.HasToken() {
		return nil, errors.New("not logged in; run `register` or `login`")
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+s.token), nil
}

// Auth lazily dials and caches the auth-service client.
func (s *Session) Auth() (authv1.AuthServiceClient, error) {
	if s.auth != nil {
		return s.auth, nil
	}
	conn, err := dial(s.addr.auth)
	if err != nil {
		return nil, fmt.Errorf("dial auth: %w", err)
	}
	s.conns = append(s.conns, conn)
	s.auth = authv1.NewAuthServiceClient(conn)
	return s.auth, nil
}

// Match lazily dials and caches the match-service unary client.
func (s *Session) Match() (matchv1.MatchServiceClient, error) {
	if s.match != nil {
		return s.match, nil
	}
	conn, err := dial(s.addr.match)
	if err != nil {
		return nil, fmt.Errorf("dial match: %w", err)
	}
	s.conns = append(s.conns, conn)
	s.match = matchv1.NewMatchServiceClient(conn)
	s.live = matchv1.NewMatchLiveServiceClient(conn)
	return s.match, nil
}

// Live returns the bidi/streaming match client (shares a connection with Match).
func (s *Session) Live() (matchv1.MatchLiveServiceClient, error) {
	if _, err := s.Match(); err != nil {
		return nil, err
	}
	return s.live, nil
}

// Rating lazily dials the rating service.
func (s *Session) Rating() (ratingv1.RatingServiceClient, error) {
	if s.rating != nil {
		return s.rating, nil
	}
	conn, err := dial(s.addr.rating)
	if err != nil {
		return nil, fmt.Errorf("dial rating: %w", err)
	}
	s.conns = append(s.conns, conn)
	s.rating = ratingv1.NewRatingServiceClient(conn)
	return s.rating, nil
}

// Notif lazily dials the notification service.
func (s *Session) Notif() (notificationv1.NotificationServiceClient, error) {
	if s.notif != nil {
		return s.notif, nil
	}
	conn, err := dial(s.addr.notif)
	if err != nil {
		return nil, fmt.Errorf("dial notification: %w", err)
	}
	s.conns = append(s.conns, conn)
	s.notif = notificationv1.NewNotificationServiceClient(conn)
	return s.notif, nil
}
