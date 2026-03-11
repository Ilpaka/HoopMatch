package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
)

// shellCmd returns the `hoopctl shell` cobra command that drops the user into a REPL.
func shellCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "shell",
		Short: "Interactive shell to drive the full HoopMatch flow without retyping flags",
		RunE: func(cmd *cobra.Command, _ []string) error {
			authAddr, _ := cmd.Flags().GetString("auth-addr")
			matchAddr, _ := cmd.Flags().GetString("match-addr")
			ratingAddr, _ := cmd.Flags().GetString("rating-addr")
			notifAddr, _ := cmd.Flags().GetString("notif-addr")
			tokenPath, _ := cmd.Flags().GetString("token-file")

			sess, err := NewSession(authAddr, matchAddr, ratingAddr, notifAddr, tokenPath)
			if err != nil {
				return err
			}
			defer sess.Close()
			return (&shell{s: sess, out: cmd.OutOrStdout(), in: bufio.NewReader(os.Stdin)}).run()
		},
	}
}

type shell struct {
	s   *Session
	out io.Writer
	in  *bufio.Reader
}

func (sh *shell) printf(f string, args ...any) { fmt.Fprintf(sh.out, f, args...) }
func (sh *shell) println(args ...any)          { fmt.Fprintln(sh.out, args...) }
func (sh *shell) errf(f string, args ...any)   { fmt.Fprintf(sh.out, "! "+f+"\n", args...) }

const banner = `
HoopMatch interactive shell. Type 'help' for commands, 'exit' to quit.
`

func (sh *shell) run() error {
	sh.println(strings.TrimSpace(banner))
	for {
		sh.printf("hoopmatch (%s)> ", sh.s.Persona())
		line, err := sh.in.ReadString('\n')
		if errors.Is(err, io.EOF) {
			sh.println()
			return nil
		}
		if err != nil {
			return err
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		args := splitArgs(line)
		switch strings.ToLower(args[0]) {
		case "help", "?":
			sh.help()
		case "exit", "quit":
			return nil
		case "register":
			sh.cmdRegister(args[1:])
		case "login":
			sh.cmdLogin(args[1:])
		case "logout":
			sh.cmdLogout()
		case "whoami":
			sh.cmdWhoami()
		case "match":
			sh.cmdMatch(args[1:])
		case "leaderboard":
			sh.cmdLeaderboard(args[1:])
		case "notify":
			sh.cmdNotify(args[1:])
		default:
			sh.errf("unknown command: %s (try 'help')", args[0])
		}
	}
}

func (sh *shell) help() {
	sh.println(`Commands:
  register <email> <password> <display name>
  login    <email> <password>
  logout
  whoami

  match create  <1v1|2v2|3v3|5v5>
  match join    <match-id> [team:1|2]
  match submit  <match-id> <score-a> <score-b>
  match confirm <match-id>
  match reject  <match-id>
  match get     <match-id>
  match list    [limit]
  match watch   <match-id>          # server-stream; press <Enter> to stop
  match live    <match-id>          # bidi-stream;   press <Enter> to stop

  leaderboard [limit]
  leaderboard watch                 # server-stream; press <Enter> to stop

  notify watch                      # server-stream; press <Enter> to stop

  help, exit`)
}

// ---------- auth ----------

func (sh *shell) cmdRegister(args []string) {
	if len(args) < 3 {
		sh.errf("usage: register <email> <password> <display name>")
		return
	}
	email, password := args[0], args[1]
	name := strings.Join(args[2:], " ")
	c, err := sh.s.Auth()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.Register(ctx, &authv1.RegisterRequest{Email: email, Password: password, DisplayName: name})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	if err := sh.s.SetToken(resp.GetAccessToken(), resp.GetUserId()); err != nil {
		sh.errf("save token: %v", err)
		return
	}
	sh.printf("registered as %s (user_id=%s)\n", name, resp.GetUserId())
}

func (sh *shell) cmdLogin(args []string) {
	if len(args) != 2 {
		sh.errf("usage: login <email> <password>")
		return
	}
	c, err := sh.s.Auth()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.Login(ctx, &authv1.LoginRequest{Email: args[0], Password: args[1]})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	if err := sh.s.SetToken(resp.GetAccessToken(), resp.GetUserId()); err != nil {
		sh.errf("save token: %v", err)
		return
	}
	sh.printf("logged in (user_id=%s)\n", resp.GetUserId())
}

func (sh *shell) cmdLogout() {
	if err := sh.s.Logout(); err != nil {
		sh.errf("%v", err)
		return
	}
	sh.println("logged out")
}

func (sh *shell) cmdWhoami() {
	if !sh.s.HasToken() {
		sh.println("not logged in")
		return
	}
	c, err := sh.s.Auth()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := c.ValidateToken(ctx, &authv1.ValidateTokenRequest{AccessToken: tokenOf(sh.s)})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	if !resp.GetValid() {
		sh.println("token is invalid (run 'login' again)")
		return
	}
	sh.printf("user_id=%s expires_at_unix=%d\n", resp.GetUserId(), resp.GetExpiresAtUnix())
}

// tokenOf is a tiny accessor to keep the Session.token field unexported.
func tokenOf(s *Session) string {
	// Re-read from file rather than expose the struct field; cheap & monotonic.
	tok, _ := s.store.Read()
	return tok
}

// ---------- match ----------

func (sh *shell) cmdMatch(args []string) {
	if len(args) == 0 {
		sh.errf("usage: match <create|join|submit|confirm|reject|get|list|watch|live> ...")
		return
	}
	switch strings.ToLower(args[0]) {
	case "create":
		sh.matchCreate(args[1:])
	case "join":
		sh.matchJoin(args[1:])
	case "submit":
		sh.matchSubmit(args[1:])
	case "confirm":
		sh.matchConfirm(args[1:], true)
	case "reject":
		sh.matchConfirm(args[1:], false)
	case "get":
		sh.matchGet(args[1:])
	case "list":
		sh.matchList(args[1:])
	case "watch":
		sh.matchWatch(args[1:])
	case "live":
		sh.matchLive(args[1:])
	default:
		sh.errf("unknown match subcommand: %s", args[0])
	}
}

func formatFor(s string) matchv1.MatchFormat {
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

func (sh *shell) matchCreate(args []string) {
	if len(args) != 1 {
		sh.errf("usage: match create <1v1|2v2|3v3|5v5>")
		return
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.CreateMatch(ctx, &matchv1.CreateMatchRequest{Format: formatFor(args[0])})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.printf("match_id=%s status=%s\n", resp.GetMatchId(), resp.GetStatus().String())
}

func (sh *shell) matchJoin(args []string) {
	if len(args) < 1 || len(args) > 2 {
		sh.errf("usage: match join <match-id> [team:1|2]")
		return
	}
	var team int32
	if len(args) == 2 {
		v, err := strconv.Atoi(args[1])
		if err != nil {
			sh.errf("team must be 1 or 2")
			return
		}
		team = int32(v)
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.JoinMatch(ctx, &matchv1.JoinMatchRequest{MatchId: args[0], PreferredTeam: team})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.printf("joined team=%d status=%s\n", resp.GetJoinedTeam(), resp.GetStatus().String())
}

func (sh *shell) matchSubmit(args []string) {
	if len(args) != 3 {
		sh.errf("usage: match submit <match-id> <score-a> <score-b>")
		return
	}
	a, errA := strconv.Atoi(args[1])
	b, errB := strconv.Atoi(args[2])
	if errA != nil || errB != nil {
		sh.errf("scores must be integers")
		return
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.SubmitResult(ctx, &matchv1.SubmitResultRequest{MatchId: args[0], TeamAScore: int32(a), TeamBScore: int32(b)})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.printf("status=%s\n", resp.GetStatus().String())
}

func (sh *shell) matchConfirm(args []string, confirmed bool) {
	if len(args) != 1 {
		if confirmed {
			sh.errf("usage: match confirm <match-id>")
		} else {
			sh.errf("usage: match reject <match-id>")
		}
		return
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.ConfirmResult(ctx, &matchv1.ConfirmResultRequest{MatchId: args[0], Confirmed: confirmed})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.printf("status=%s\n", resp.GetStatus().String())
}

func (sh *shell) matchGet(args []string) {
	if len(args) != 1 {
		sh.errf("usage: match get <match-id>")
		return
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.GetMatch(ctx, &matchv1.GetMatchRequest{MatchId: args[0]})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	m := resp.GetMatch()
	sh.printf("match_id=%s status=%s score=%d-%d team_a=%v team_b=%v\n",
		m.GetId(), m.GetStatus().String(), m.GetTeamAScore(), m.GetTeamBScore(),
		m.GetTeamAPlayerIds(), m.GetTeamBPlayerIds())
}

func (sh *shell) matchList(args []string) {
	limit := int32(10)
	if len(args) == 1 {
		if v, err := strconv.Atoi(args[0]); err == nil && v > 0 {
			limit = int32(v)
		}
	}
	c, err := sh.s.Match()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.ListMyMatches(ctx, &matchv1.ListMyMatchesRequest{Limit: limit})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	if len(resp.GetMatches()) == 0 {
		sh.println("no matches yet")
		return
	}
	for _, m := range resp.GetMatches() {
		sh.printf("  %s  %s  %d-%d\n", m.GetId(), m.GetStatus().String(), m.GetTeamAScore(), m.GetTeamBScore())
	}
}

// ---------- streaming helpers ----------

// runStream runs onEvent until either it returns an error or the user presses Enter.
// onEvent must respect the supplied context for cancellation; returning io.EOF means clean end.
func (sh *shell) runStream(label string, run func(ctx context.Context) error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sh.printf("%s started. press <Enter> to stop.\n", label)

	errCh := make(chan error, 1)
	go func() { errCh <- run(ctx) }()

	stopCh := make(chan struct{}, 1)
	go func() {
		// Read until Enter. ReadString may return error if ctx cancelled stdin (it won't —
		// stdin keeps blocking), but stream-side cancellation triggers errCh first.
		_, _ = sh.in.ReadString('\n')
		stopCh <- struct{}{}
	}()

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
			sh.errf("stream: %v", err)
		}
		// drain stop reader too so subsequent input is fresh; user must press Enter once.
		sh.println("stream ended. press <Enter> to return to prompt.")
		<-stopCh
	case <-stopCh:
		cancel()
		<-errCh
		sh.println("stopped.")
	}
}

func (sh *shell) matchWatch(args []string) {
	if len(args) != 1 {
		sh.errf("usage: match watch <match-id>")
		return
	}
	lc, err := sh.s.Live()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	matchID := args[0]
	sh.runStream("watch "+matchID, func(ctx context.Context) error {
		ctx, err := sh.s.AuthCtx(ctx)
		if err != nil {
			return err
		}
		stream, err := lc.WatchMatch(ctx, &matchv1.WatchMatchRequest{MatchId: matchID})
		if err != nil {
			return err
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				return err
			}
			sh.printf("< %-32s score=%d-%d actor=%s\n",
				ev.GetType().String(), ev.GetTeamAScore(), ev.GetTeamBScore(), short(ev.GetActorUserId()))
		}
	})
}

func (sh *shell) matchLive(args []string) {
	if len(args) != 1 {
		sh.errf("usage: match live <match-id>")
		return
	}
	lc, err := sh.s.Live()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	matchID := args[0]
	sh.runStream("live "+matchID, func(ctx context.Context) error {
		ctx, err := sh.s.AuthCtx(ctx)
		if err != nil {
			return err
		}
		stream, err := lc.LiveSession(ctx)
		if err != nil {
			return err
		}
		// announce ourselves so the server has a match_id to bind the session to
		if err := stream.Send(&matchv1.PlayerEvent{
			MatchId: matchID,
			Type:    matchv1.PlayerEventType_PLAYER_EVENT_TYPE_READY,
		}); err != nil {
			return err
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				return err
			}
			sh.printf("< %-32s score=%d-%d actor=%s\n",
				ev.GetType().String(), ev.GetTeamAScore(), ev.GetTeamBScore(), short(ev.GetActorUserId()))
		}
	})
}

// ---------- leaderboard ----------

func (sh *shell) cmdLeaderboard(args []string) {
	if len(args) >= 1 && strings.EqualFold(args[0], "watch") {
		sh.leaderboardWatch()
		return
	}
	limit := int32(10)
	if len(args) == 1 {
		if v, err := strconv.Atoi(args[0]); err == nil && v > 0 {
			limit = int32(v)
		}
	}
	c, err := sh.s.Rating()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx, err = sh.s.AuthCtx(ctx)
	if err != nil {
		sh.errf("%v", err)
		return
	}
	resp, err := c.GetLeaderboard(ctx, &ratingv1.GetLeaderboardRequest{Limit: limit})
	if err != nil {
		sh.errf("%v", err)
		return
	}
	if len(resp.GetTop()) == 0 {
		sh.println("leaderboard empty")
		return
	}
	for i, p := range resp.GetTop() {
		sh.printf("  %2d. %s  rating=%d  w=%d  l=%d\n", i+1, short(p.GetUserId()), p.GetRating(), p.GetWins(), p.GetLosses())
	}
}

func (sh *shell) leaderboardWatch() {
	c, err := sh.s.Rating()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.runStream("leaderboard watch", func(ctx context.Context) error {
		ctx, err := sh.s.AuthCtx(ctx)
		if err != nil {
			return err
		}
		stream, err := c.WatchLeaderboard(ctx, &ratingv1.WatchLeaderboardRequest{TopN: 10})
		if err != nil {
			return err
		}
		for {
			upd, err := stream.Recv()
			if err != nil {
				return err
			}
			sh.printf("< leaderboard update (%d entries)\n", len(upd.GetTop()))
			for i, p := range upd.GetTop() {
				sh.printf("    %2d. %s  rating=%d  w/l=%d/%d\n", i+1, short(p.GetUserId()), p.GetRating(), p.GetWins(), p.GetLosses())
			}
		}
	})
}

// ---------- notifications ----------

func (sh *shell) cmdNotify(args []string) {
	if len(args) == 0 || !strings.EqualFold(args[0], "watch") {
		sh.errf("usage: notify watch")
		return
	}
	c, err := sh.s.Notif()
	if err != nil {
		sh.errf("%v", err)
		return
	}
	sh.runStream("notify watch", func(ctx context.Context) error {
		ctx, err := sh.s.AuthCtx(ctx)
		if err != nil {
			return err
		}
		stream, err := c.SubscribeNotifications(ctx, &notificationv1.SubscribeNotificationsRequest{})
		if err != nil {
			return err
		}
		for {
			n, err := stream.Recv()
			if err != nil {
				return err
			}
			sh.printf("< [%s] %s — %s\n", n.GetType().String(), n.GetTitle(), n.GetBody())
		}
	})
}

// ---------- helpers ----------

// splitArgs tokenises a shell line. It supports very basic double-quoting:
//
//	register a@a longpw "John Doe"
func splitArgs(line string) []string {
	var out []string
	var cur strings.Builder
	inQuote := false
	for _, r := range line {
		switch {
		case r == '"':
			inQuote = !inQuote
		case !inQuote && (r == ' ' || r == '\t'):
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

// short returns the first segment of a uuid-like string for compact display.
func short(id string) string {
	if i := strings.IndexByte(id, '-'); i > 0 {
		return id[:i]
	}
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
