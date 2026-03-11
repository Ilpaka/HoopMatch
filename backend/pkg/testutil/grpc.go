// Package testutil contains shared test helpers.
package testutil

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// BufServer is an in-memory gRPC server backed by bufconn.
// Use it for tests that exercise the full grpc handler stack without sockets.
type BufServer struct {
	Server   *grpc.Server
	Listener *bufconn.Listener
}

// NewBufServer creates a new bufconn server. Configure interceptors via opts.
func NewBufServer(opts ...grpc.ServerOption) *BufServer {
	const bufSize = 1024 * 1024
	return &BufServer{
		Server:   grpc.NewServer(opts...),
		Listener: bufconn.Listen(bufSize),
	}
}

// Start serves the gRPC server in a goroutine and stops it on test cleanup.
func (b *BufServer) Start(t *testing.T) {
	t.Helper()
	go func() { _ = b.Server.Serve(b.Listener) }()
	t.Cleanup(func() {
		b.Server.Stop()
		_ = b.Listener.Close()
	})
}

// Dial returns a *grpc.ClientConn that talks to the bufconn server.
func (b *BufServer) Dial(t *testing.T) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough://bufnet",
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return b.Listener.DialContext(context.Background())
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("bufconn dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
