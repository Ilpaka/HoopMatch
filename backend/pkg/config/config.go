// Package config loads service configuration from environment variables.
package config

import (
	"fmt"

	"github.com/kelseyhightower/envconfig"
)

// Common is shared by every service.
type Common struct {
	Env         string `envconfig:"ENV" default:"dev"`
	GRPCPort    int    `envconfig:"GRPC_PORT" required:"true"`
	MetricsPort int    `envconfig:"METRICS_PORT" default:"0"`
	JWTSecret   string `envconfig:"JWT_SECRET" required:"true"`
	LogLevel    string `envconfig:"LOG_LEVEL" default:"info"`
}

// Postgres holds the connection URL.
type Postgres struct {
	URL string `envconfig:"DB_URL" required:"true"`
}

// Kafka holds broker addresses.
type Kafka struct {
	Brokers       []string `envconfig:"KAFKA_BROKERS" default:"localhost:9092"`
	ConsumerGroup string   `envconfig:"KAFKA_GROUP" default:""`
}

// Redis holds connection info.
type Redis struct {
	Addr     string `envconfig:"REDIS_ADDR" default:"localhost:6379"`
	Password string `envconfig:"REDIS_PASSWORD" default:""`
	DB       int    `envconfig:"REDIS_DB" default:"0"`
}

// Services holds gRPC addresses of dependent services.
type Services struct {
	RatingAddr       string `envconfig:"RATING_ADDR" default:""`
	NotificationAddr string `envconfig:"NOTIF_ADDR" default:""`
	AuthAddr         string `envconfig:"AUTH_ADDR" default:""`
}

// Load populates dst from environment variables. dst must be a pointer to a struct.
func Load(dst any) error {
	if err := envconfig.Process("", dst); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	return nil
}
