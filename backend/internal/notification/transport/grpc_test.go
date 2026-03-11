package transport_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/transport"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	"github.com/ilyapanov/hoopmatch/backend/pkg/testutil"
)

type allowAll struct{ uid string }

func (a allowAll) ValidateToken(_ context.Context, _ string) (string, error) { return a.uid, nil }

func boot(t *testing.T, uid string) notificationv1.NotificationServiceClient {
	t.Helper()
	h := hub.New(16)
	svc := service.New(h)

	bs := testutil.NewBufServer(
		grpc.ChainUnaryInterceptor(interceptors.UnaryAuth(allowAll{uid: uid})),
		grpc.ChainStreamInterceptor(interceptors.StreamAuth(allowAll{uid: uid})),
	)
	notificationv1.RegisterNotificationServiceServer(bs.Server, transport.NewServer(svc))
	bs.Start(t)
	return notificationv1.NewNotificationServiceClient(bs.Dial(t))
}

func authCtx() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer x")
}

func TestSendNotification(t *testing.T) {
	t.Parallel()
	c := boot(t, "operator")
	resp, err := c.SendNotification(authCtx(), &notificationv1.SendNotificationRequest{
		UserId: "u1", Type: notificationv1.NotificationType_NOTIFICATION_TYPE_MATCH_STARTED,
		Title: "Started",
	})
	require.NoError(t, err)
	assert.NotEmpty(t, resp.GetNotificationId())
}

func TestSendNotification_MissingUser(t *testing.T) {
	t.Parallel()
	c := boot(t, "operator")
	_, err := c.SendNotification(authCtx(), &notificationv1.SendNotificationRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSubscribeAndReceive(t *testing.T) {
	t.Parallel()
	c := boot(t, "u1")

	ctx, cancel := context.WithCancel(authCtx())
	defer cancel()
	stream, err := c.SubscribeNotifications(ctx, &notificationv1.SubscribeNotificationsRequest{})
	require.NoError(t, err)

	time.Sleep(50 * time.Millisecond)
	_, err = c.SendNotification(authCtx(), &notificationv1.SendNotificationRequest{
		UserId: "u1", Type: notificationv1.NotificationType_NOTIFICATION_TYPE_RATING_CHANGED,
		Title: "+16",
	})
	require.NoError(t, err)

	n, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, "u1", n.GetUserId())
	assert.Equal(t, "+16", n.GetTitle())
}
