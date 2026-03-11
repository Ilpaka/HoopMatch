package notification

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	notificationv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/notification/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/hub"
	notifkafka "github.com/ilyapanov/hoopmatch/backend/internal/notification/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/notification/transport"
	pkgauth "github.com/ilyapanov/hoopmatch/backend/pkg/auth"
	"github.com/ilyapanov/hoopmatch/backend/pkg/config"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
	"github.com/ilyapanov/hoopmatch/backend/pkg/logger"
	"github.com/ilyapanov/hoopmatch/backend/pkg/observability"
)

// Config holds the notification service configuration.
type Config struct {
	config.Common
	config.Kafka
}

// App runs the notification service.
type App struct {
	log     *zap.Logger
	grpcSrv *grpc.Server
	gListen net.Listener
	metrics *observability.MetricsServer

	consumer *notifkafka.Consumer
	cancelFn context.CancelFunc

	stopOnce sync.Once
}

// New wires the notification app.
func New(_ context.Context) (*App, error) {
	var cfg Config
	if err := config.Load(&cfg); err != nil {
		return nil, err
	}
	log, err := logger.New(cfg.Env, cfg.LogLevel)
	if err != nil {
		return nil, err
	}

	h := hub.New(32)
	svc := service.New(h)

	issuer, err := pkgauth.NewIssuer(cfg.JWTSecret, 24*time.Hour)
	if err != nil {
		return nil, err
	}
	validator := pkgauth.JWTValidator{Issuer: issuer}

	reg := observability.NewRegistry()
	m := interceptors.NewMetrics(reg)

	grpcSrv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			interceptors.UnaryRecovery(log),
			interceptors.UnaryLogging(log),
			m.Unary(),
			interceptors.UnaryAuth(validator),
		),
		grpc.ChainStreamInterceptor(
			interceptors.StreamRecovery(log),
			interceptors.StreamLogging(log),
			m.Stream(),
			interceptors.StreamAuth(validator),
		),
	)
	notificationv1.RegisterNotificationServiceServer(grpcSrv, transport.NewServer(svc))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	reflection.Register(grpcSrv)

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return nil, err
	}

	consumer := pkgkafka.NewConsumer(pkgkafka.ConsumerConfig{
		Brokers: cfg.Brokers,
		Topic:   matchkafka.Topic,
		GroupID: notifkafka.ConsumerName,
	})
	kc := notifkafka.New(consumer, svc, log)

	var ms *observability.MetricsServer
	if cfg.MetricsPort > 0 {
		ms = observability.NewMetricsServer(fmt.Sprintf(":%d", cfg.MetricsPort), reg)
	}

	return &App{
		log: log, grpcSrv: grpcSrv, gListen: listener, metrics: ms, consumer: kc,
	}, nil
}

// Run starts gRPC + consumer.
func (a *App) Run() error {
	a.log.Info("notification grpc listening", zap.String("addr", a.gListen.Addr().String()))
	errCh := make(chan error, 3)
	ctx, cancel := context.WithCancel(context.Background())
	a.cancelFn = cancel

	if a.metrics != nil {
		go func() { errCh <- a.metrics.Run() }()
	}
	go func() { errCh <- a.consumer.Run(ctx) }()
	go func() { errCh <- a.grpcSrv.Serve(a.gListen) }()

	err := <-errCh
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

// Stop gracefully shuts the service down.
func (a *App) Stop() {
	a.stopOnce.Do(func() {
		a.log.Info("notification: shutting down")
		if a.cancelFn != nil {
			a.cancelFn()
		}
		if a.metrics != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = a.metrics.Shutdown(ctx)
		}
		_ = a.consumer.Close()
		a.grpcSrv.GracefulStop()
		logger.Sync(a.log)
	})
}
