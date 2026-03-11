package match

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	matchv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/match/v1"
	ratingv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/rating/v1"
	matchkafka "github.com/ilyapanov/hoopmatch/backend/internal/match/kafka"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/livehub"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/match/transport"
	pkgauth "github.com/ilyapanov/hoopmatch/backend/pkg/auth"
	"github.com/ilyapanov/hoopmatch/backend/pkg/config"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	"github.com/ilyapanov/hoopmatch/backend/pkg/logger"
	"github.com/ilyapanov/hoopmatch/backend/pkg/observability"
	"github.com/ilyapanov/hoopmatch/backend/pkg/postgres"
)

// Config is the runtime configuration for the match service.
type Config struct {
	config.Common
	config.Postgres
	config.Kafka
	config.Services
}

// App runs the match service.
type App struct {
	log     *zap.Logger
	grpcSrv *grpc.Server
	gListen net.Listener
	metrics *observability.MetricsServer

	ratingConn *grpc.ClientConn
	kafkaPub   *matchkafka.ProducerPublisher

	stopOnce sync.Once
}

// New wires the application.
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

	hub := livehub.New(64)
	pub := matchkafka.NewPublisher(cfg.Brokers)

	var ratingClient service.RatingClient
	var ratingConn *grpc.ClientConn
	if cfg.RatingAddr != "" {
		ratingConn, err = grpc.NewClient(cfg.RatingAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("dial rating: %w", err)
		}
		ratingClient = ratingClientAdapter{c: ratingv1.NewRatingServiceClient(ratingConn)}
	}

	svc := service.New(repository.NewMatchRepo(pool), liveAdapter{hub}, pub, ratingClient)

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
	matchv1.RegisterMatchServiceServer(grpcSrv, transport.NewMatchServer(svc))
	matchv1.RegisterMatchLiveServiceServer(grpcSrv, transport.NewLiveServer(svc, hub))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("match.v1.MatchService", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("match.v1.MatchLiveService", healthpb.HealthCheckResponse_SERVING)

	reflection.Register(grpcSrv)

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return nil, err
	}

	var ms *observability.MetricsServer
	if cfg.MetricsPort > 0 {
		ms = observability.NewMetricsServer(fmt.Sprintf(":%d", cfg.MetricsPort), reg)
	}

	return &App{
		log:        log,
		grpcSrv:    grpcSrv,
		gListen:    listener,
		metrics:    ms,
		ratingConn: ratingConn,
		kafkaPub:   pub,
	}, nil
}

// Run serves gRPC and metrics until one of them fails.
func (a *App) Run() error {
	a.log.Info("match grpc listening", zap.String("addr", a.gListen.Addr().String()))
	errCh := make(chan error, 2)
	if a.metrics != nil {
		go func() { errCh <- a.metrics.Run() }()
	}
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
		a.log.Info("match: shutting down")
		if a.metrics != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = a.metrics.Shutdown(ctx)
		}
		a.grpcSrv.GracefulStop()
		if a.kafkaPub != nil {
			_ = a.kafkaPub.Close()
		}
		if a.ratingConn != nil {
			_ = a.ratingConn.Close()
		}
		logger.Sync(a.log)
	})
}

// liveAdapter satisfies service.LivePublisher
type liveAdapter struct{ hub *livehub.Hub }

func (l liveAdapter) Publish(matchID string, ev *matchv1.MatchEvent) {
	l.hub.Publish(matchID, ev)
}

// ratingClientAdapter bridges the generated gRPC client (with vararg CallOption)
// to the service.RatingClient interface.
type ratingClientAdapter struct{ c ratingv1.RatingServiceClient }

func (a ratingClientAdapter) CalculateRating(ctx context.Context, in *ratingv1.CalculateRatingRequest) (*ratingv1.CalculateRatingResponse, error) {
	return a.c.CalculateRating(ctx, in)
}
