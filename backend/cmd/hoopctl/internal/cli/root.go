// Package cli implements the hoopctl command-line client.
package cli

import (
	"github.com/spf13/cobra"
)

// Root returns the cobra command tree for hoopctl.
func Root() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "hoopctl",
		Short: "HoopMatch command-line client",
	}
	cmd.PersistentFlags().String("auth-addr", "localhost:50051", "auth service gRPC address")
	cmd.PersistentFlags().String("match-addr", "localhost:50052", "match service gRPC address")
	cmd.PersistentFlags().String("rating-addr", "localhost:50053", "rating service gRPC address")
	cmd.PersistentFlags().String("notif-addr", "localhost:50054", "notification service gRPC address")
	cmd.PersistentFlags().String("token-file", defaultTokenFile(), "where to persist the access token")

	cmd.AddCommand(
		registerCmd(),
		loginCmd(),
		whoamiCmd(),
		matchCmd(),
		leaderboardCmd(),
		notifyCmd(),
		shellCmd(),
	)
	return cmd
}
