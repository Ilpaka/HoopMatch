package rating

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

	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	ratingkafka "github.com/ilyapanov/hoopmatch/backend/internal/rating/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/rating/transport"
	pkgauth "github.com/ilyapanov/hoopmatch/backend/pkg/auth"
	"github.com/ilyapanov/hoopmatch/backend/pkg/config"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	pkgkafka "github.com/ilyapanov/hoopmatch/backend/pkg/kafka"
	"github.com/ilyapanov/hoopmatch/backend/pkg/logger"
	"github.com/ilyapanov/hoopmatch/backend/pkg/observability"
	"github.com/ilyapanov/hoopmatch/backend/pkg/postgres"
)

// Config holds the rating service configuration.
type Config struct {
	config.Common
	config.Postgres
	config.Kafka
}

// App runs the rating service.
type App struct {
	log     *zap.Logger
	grpcSrv *grpc.Server
	gListen net.Listener
	metrics *observability.MetricsServer

	consumer *ratingkafka.Consumer
	cancelFn context.CancelFunc
	stopOnce sync.Once
}

// New wires the rating service.
func New(ctx context.Context) (*App, error) {
	var cfg Config
	if err := config.Load(&cfg); err != nil {
		return nil, err
	}
	log, err := logger.New(cfg.Env, cfg.LogLevel)
	if err != nil {
		return nil, err
	}

	pool, err := postgres.New(ctx, postgres.Config{URL: cfg.URL, MaxConns: 10})
	if err != nil {
		return nil, err
	}
	if err := Migrate(ctx, pool); err != nil {
		return nil, err
	}

	repo := repository.New(pool)
	svc := service.New(repo, service.PoolTxRunner{Pool: pool})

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
	ratingv1.RegisterRatingServiceServer(grpcSrv, transport.NewServer(svc))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("rating.v1.RatingService", healthpb.HealthCheckResponse_SERVING)

	reflection.Register(grpcSrv)

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return nil, err
	}

	consumer := pkgkafka.NewConsumer(pkgkafka.ConsumerConfig{
		Brokers: cfg.Brokers,
		Topic:   matchkafka.Topic,
		GroupID: ratingkafka.ConsumerName,
	})
	idem := pkgkafka.NewIdempotent(pool, repo, ratingkafka.ConsumerName)
	kc := ratingkafka.New(consumer, idem, svc, log)

	var ms *observability.MetricsServer
	if cfg.MetricsPort > 0 {
		ms = observability.NewMetricsServer(fmt.Sprintf(":%d", cfg.MetricsPort), reg)
	}

	return &App{
		log:      log,
		grpcSrv:  grpcSrv,
		gListen:  listener,
		metrics:  ms,
		consumer: kc,
	}, nil
}

// Run starts the gRPC server, the metrics server, and the kafka consumer.
func (a *App) Run() error {
	a.log.Info("rating grpc listening", zap.String("addr", a.gListen.Addr().String()))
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
		a.log.Info("rating: shutting down")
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
