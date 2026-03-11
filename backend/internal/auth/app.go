package auth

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

	authv1 "github.com/ilyapanov/hoopmatch/backend/gen/go/auth/v1"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/repository"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/service"
	"github.com/ilyapanov/hoopmatch/backend/internal/auth/transport"
	pkgauth "github.com/ilyapanov/hoopmatch/backend/pkg/auth"
	"github.com/ilyapanov/hoopmatch/backend/pkg/config"
	"github.com/ilyapanov/hoopmatch/backend/pkg/grpcx/interceptors"
	"github.com/ilyapanov/hoopmatch/backend/pkg/logger"
	"github.com/ilyapanov/hoopmatch/backend/pkg/observability"
	"github.com/ilyapanov/hoopmatch/backend/pkg/postgres"
)

// Config is the auth service configuration.
type Config struct {
	config.Common
	config.Postgres
}

// App is a runnable auth service.
type App struct {
	log     *zap.Logger
	grpcSrv *grpc.Server
	gListen net.Listener
	metrics *observability.MetricsServer

	stopOnce sync.Once
}

// New wires all dependencies.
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

	issuer, err := pkgauth.NewIssuer(cfg.JWTSecret, 24*time.Hour)
	if err != nil {
		return nil, err
	}
	svc := service.New(repository.NewUserRepo(pool), issuer, nil)

	reg := observability.NewRegistry()
	m := interceptors.NewMetrics(reg)

	grpcSrv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			interceptors.UnaryRecovery(log),
			interceptors.UnaryLogging(log),
			m.Unary(),
			interceptors.UnaryAuth(authValidator{svc: svc}),
		),
		grpc.ChainStreamInterceptor(
			interceptors.StreamRecovery(log),
			interceptors.StreamLogging(log),
			m.Stream(),
			interceptors.StreamAuth(authValidator{svc: svc}),
		),
	)
	authv1.RegisterAuthServiceServer(grpcSrv, transport.NewServer(svc))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("auth.v1.AuthService", healthpb.HealthCheckResponse_SERVING)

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
		log:     log,
		grpcSrv: grpcSrv,
		gListen: listener,
		metrics: ms,
	}, nil
}

// Run blocks until the server stops.
func (a *App) Run() error {
	a.log.Info("auth grpc listening", zap.String("addr", a.gListen.Addr().String()))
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

// Stop performs graceful shutdown.
func (a *App) Stop() {
	a.stopOnce.Do(func() {
		a.log.Info("auth: shutting down")
		if a.metrics != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = a.metrics.Shutdown(ctx)
		}
		a.grpcSrv.GracefulStop()
		logger.Sync(a.log)
	})
}

// authValidator adapts service.AuthService to interceptors.TokenValidator.
type authValidator struct{ svc *service.AuthService }

func (v authValidator) ValidateToken(ctx context.Context, token string) (string, error) {
	return v.svc.ValidateForInterceptor(ctx, token)
}
