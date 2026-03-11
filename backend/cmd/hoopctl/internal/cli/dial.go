package cli

import (
	"context"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// dialOpts produces the standard insecure dial options used for local development.
func dialOpts() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

// withAuth attaches the persisted bearer token (if any) to the outgoing context.
func withAuth(ctx context.Context, cmd *cobra.Command) (context.Context, error) {
	path, _ := cmd.Flags().GetString("token-file")
	tok, err := (TokenStore{Path: path}).Read()
	if err != nil {
		return nil, err
	}
	if tok == "" {
		return ctx, nil
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok), nil
}

// dial opens a grpc.ClientConn to addr using the standard options.
func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, dialOpts()...)
}
