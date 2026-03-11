// Package transport adapts the notification service to gRPC.
package transport

import (
	"context"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/errs"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
)

// Server implements notificationv1.NotificationServiceServer.
type Server struct {
	notificationv1.UnimplementedNotificationServiceServer
	svc *service.Service
}

// NewServer constructs the gRPC handler.
func NewServer(svc *service.Service) *Server { return &Server{svc: svc} }

// SendNotification implements NotificationService/SendNotification (internal-only).
func (s *Server) SendNotification(ctx context.Context, req *notificationv1.SendNotificationRequest) (*notificationv1.SendNotificationResponse, error) {
	if req.GetUserId() == "" {
		return nil, errs.Invalid("user_id required")
	}
	id := s.svc.Send(ctx, req.GetUserId(), req.GetType(), req.GetTitle(), req.GetBody(), req.GetPayload())
	return &notificationv1.SendNotificationResponse{NotificationId: id}, nil
}

// SubscribeNotifications implements NotificationService/SubscribeNotifications (server stream).
func (s *Server) SubscribeNotifications(_ *notificationv1.SubscribeNotificationsRequest, stream notificationv1.NotificationService_SubscribeNotificationsServer) error {
	uid := interceptors.UserIDFromContext(stream.Context())
	if uid == "" {
		return errs.Unauthenticated("missing user")
	}
	sub, cancel := s.svc.Subscribe(uid)
	defer cancel()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-sub.Done:
			return nil
		case n := <-sub.Events:
			if err := stream.Send(n); err != nil {
				return err
			}
		}
	}
}
