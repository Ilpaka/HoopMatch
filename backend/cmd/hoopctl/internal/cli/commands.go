package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
)

func registerCmd() *cobra.Command {
	var email, password, name string
	c := &cobra.Command{
		Use:   "register",
		Short: "Register a new user",
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr, _ := cmd.Flags().GetString("auth-addr")
			conn, err := dial(addr)
			if err != nil {
				return err
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			resp, err := authv1.NewAuthServiceClient(conn).Register(ctx, &authv1.RegisterRequest{
				Email: email, Password: password, DisplayName: name,
			})
			if err != nil {
				return err
			}
			path, _ := cmd.Flags().GetString("token-file")
			if err := (TokenStore{Path: path}).Write(resp.GetAccessToken()); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "registered user_id=%s\n", resp.GetUserId())
			return nil
		},
	}
	c.Flags().StringVar(&email, "email", "", "email")
	c.Flags().StringVar(&password, "password", "", "password")
	c.Flags().StringVar(&name, "name", "", "display name")
	_ = c.MarkFlagRequired("email")
	_ = c.MarkFlagRequired("password")
	_ = c.MarkFlagRequired("name")
	return c
}

func loginCmd() *cobra.Command {
	var email, password string
	c := &cobra.Command{
		Use:   "login",
		Short: "Authenticate and persist an access token",
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr, _ := cmd.Flags().GetString("auth-addr")
			conn, err := dial(addr)
			if err != nil {
				return err
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := authv1.NewAuthServiceClient(conn).Login(ctx, &authv1.LoginRequest{
				Email: email, Password: password,
			})
			if err != nil {
				return err
			}
			path, _ := cmd.Flags().GetString("token-file")
			if err := (TokenStore{Path: path}).Write(resp.GetAccessToken()); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "logged in user_id=%s\n", resp.GetUserId())
			return nil
		},
	}
	c.Flags().StringVar(&email, "email", "", "email")
	c.Flags().StringVar(&password, "password", "", "password")
	_ = c.MarkFlagRequired("email")
	_ = c.MarkFlagRequired("password")
	return c
}

func whoamiCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "whoami",
		Short: "Validate the current access token",
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr, _ := cmd.Flags().GetString("auth-addr")
			conn, err := dial(addr)
			if err != nil {
				return err
			}
			defer conn.Close()

			path, _ := cmd.Flags().GetString("token-file")
			tok, err := (TokenStore{Path: path}).Read()
			if err != nil {
				return err
			}
			if tok == "" {
				return errors.New("no token persisted; run `hoopctl login`")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			resp, err := authv1.NewAuthServiceClient(conn).ValidateToken(ctx, &authv1.ValidateTokenRequest{AccessToken: tok})
			if err != nil {
				return err
			}
			if !resp.GetValid() {
				return errors.New("token is invalid")
			}
			fmt.Fprintf(cmd.OutOrStdout(), "user_id=%s expires_at=%d\n", resp.GetUserId(), resp.GetExpiresAtUnix())
			return nil
		},
	}
}

func matchCmd() *cobra.Command {
	c := &cobra.Command{
		Use:   "match",
		Short: "Match operations",
	}
	c.AddCommand(matchCreateCmd(), matchJoinCmd(), matchSubmitCmd(), matchConfirmCmd(), matchGetCmd(), matchListCmd(), matchWatchCmd(), matchLiveCmd())
	return c
}

func parseFormat(s string) matchv1.MatchFormat {
	switch strings.ToLower(s) {
	case "1v1":
		return matchv1.MatchFormat_MATCH_FORMAT_ONE_VS_ONE
	case "2v2":
		return matchv1.MatchFormat_MATCH_FORMAT_TWO_VS_TWO
	case "3v3":
		return matchv1.MatchFormat_MATCH_FORMAT_THREE_VS_THREE
	case "5v5":
		return matchv1.MatchFormat_MATCH_FORMAT_FIVE_VS_FIVE
	}
	return matchv1.MatchFormat_MATCH_FORMAT_UNSPECIFIED
}

func dialMatchClient(cmd *cobra.Command) (matchv1.MatchServiceClient, matchv1.MatchLiveServiceClient, func(), error) {
	addr, _ := cmd.Flags().GetString("match-addr")
	conn, err := dial(addr)
	if err != nil {
		return nil, nil, nil, err
	}
	return matchv1.NewMatchServiceClient(conn), matchv1.NewMatchLiveServiceClient(conn), func() { _ = conn.Close() }, nil
}

func matchCreateCmd() *cobra.Command {
	var format string
	c := &cobra.Command{
		Use:   "create",
		Short: "Create a new match",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.CreateMatch(ctx, &matchv1.CreateMatchRequest{Format: parseFormat(format)})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().StringVar(&format, "format", "1v1", "match format")
	return c
}

func matchJoinCmd() *cobra.Command {
	var matchID string
	var team int32
	c := &cobra.Command{
		Use:   "join",
		Short: "Join an existing match",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.JoinMatch(ctx, &matchv1.JoinMatchRequest{MatchId: matchID, PreferredTeam: team})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	c.Flags().Int32Var(&team, "team", 0, "0=auto, 1=A, 2=B")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func matchSubmitCmd() *cobra.Command {
	var matchID string
	var a, b int32
	c := &cobra.Command{
		Use:   "submit",
		Short: "Submit a match result",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.SubmitResult(ctx, &matchv1.SubmitResultRequest{MatchId: matchID, TeamAScore: a, TeamBScore: b})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	c.Flags().Int32Var(&a, "a", 0, "team A score")
	c.Flags().Int32Var(&b, "b", 0, "team B score")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func matchConfirmCmd() *cobra.Command {
	var matchID string
	var reject bool
	c := &cobra.Command{
		Use:   "confirm",
		Short: "Confirm or reject a submitted match result",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.ConfirmResult(ctx, &matchv1.ConfirmResultRequest{MatchId: matchID, Confirmed: !reject})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	c.Flags().BoolVar(&reject, "reject", false, "reject instead of confirm")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func matchGetCmd() *cobra.Command {
	var matchID string
	c := &cobra.Command{
		Use:   "get",
		Short: "Fetch a match by id",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.GetMatch(ctx, &matchv1.GetMatchRequest{MatchId: matchID})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func matchListCmd() *cobra.Command {
	var limit int32
	c := &cobra.Command{
		Use:   "list",
		Short: "List matches the user participates in",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mc, _, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := mc.ListMyMatches(ctx, &matchv1.ListMyMatchesRequest{Limit: limit})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		},
	}
	c.Flags().Int32Var(&limit, "limit", 10, "max items")
	return c
}

func matchWatchCmd() *cobra.Command {
	var matchID string
	c := &cobra.Command{
		Use:   "watch",
		Short: "Subscribe to a match's live event stream",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, lc, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			stream, err := lc.WatchMatch(ctx, &matchv1.WatchMatchRequest{MatchId: matchID})
			if err != nil {
				return err
			}
			for {
				ev, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				_ = json.NewEncoder(cmd.OutOrStdout()).Encode(ev)
			}
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func matchLiveCmd() *cobra.Command {
	var matchID string
	c := &cobra.Command{
		Use:   "live",
		Short: "Send a single SCORE_CHANGED event and stream replies until cancelled",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, lc, closer, err := dialMatchClient(cmd)
			if err != nil {
				return err
			}
			defer closer()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			stream, err := lc.LiveSession(ctx)
			if err != nil {
				return err
			}
			if err := stream.Send(&matchv1.PlayerEvent{
				MatchId: matchID, Type: matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY,
				OccurredAtUnix: time.Now().Unix(),
			}); err != nil {
				return err
			}
			for {
				ev, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				_ = json.NewEncoder(cmd.OutOrStdout()).Encode(ev)
			}
		},
	}
	c.Flags().StringVar(&matchID, "match-id", "", "")
	_ = c.MarkFlagRequired("match-id")
	return c
}

func leaderboardCmd() *cobra.Command {
	var limit int32
	var watch bool
	c := &cobra.Command{
		Use:   "leaderboard",
		Short: "Print or follow the leaderboard",
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr, _ := cmd.Flags().GetString("rating-addr")
			conn, err := dial(addr)
			if err != nil {
				return err
			}
			defer conn.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			rc := ratingv1.NewRatingServiceClient(conn)
			if !watch {
				resp, err := rc.GetLeaderboard(ctx, &ratingv1.GetLeaderboardRequest{Limit: limit})
				if err != nil {
					return err
				}
				return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
			}
			stream, err := rc.WatchLeaderboard(ctx, &ratingv1.WatchLeaderboardRequest{TopN: limit})
			if err != nil {
				return err
			}
			for {
				upd, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				_ = json.NewEncoder(cmd.OutOrStdout()).Encode(upd)
			}
		},
	}
	c.Flags().Int32Var(&limit, "limit", 10, "top N")
	c.Flags().BoolVar(&watch, "watch", false, "stream updates")
	return c
}

func notifyCmd() *cobra.Command {
	c := &cobra.Command{Use: "notify", Short: "Notifications"}
	c.AddCommand(&cobra.Command{
		Use:   "watch",
		Short: "Subscribe to the current user's notification stream",
		RunE: func(cmd *cobra.Command, _ []string) error {
			addr, _ := cmd.Flags().GetString("notif-addr")
			conn, err := dial(addr)
			if err != nil {
				return err
			}
			defer conn.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx, err = withAuth(ctx, cmd)
			if err != nil {
				return err
			}
			stream, err := notificationv1.NewNotificationServiceClient(conn).SubscribeNotifications(ctx, &notificationv1.SubscribeNotificationsRequest{})
			if err != nil {
				return err
			}
			for {
				n, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				_ = json.NewEncoder(cmd.OutOrStdout()).Encode(n)
			}
		},
	})
	return c
}
