package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/config"
)

func TestLoad_Common(t *testing.T) {
	t.Setenv("GRPC_PORT", "50051")
	t.Setenv("JWT_SECRET", "secret-secret-secret")

	var cfg config.Common
	require.NoError(t, config.Load(&cfg))

	assert.Equal(t, 50051, cfg.GRPCPort)
	assert.Equal(t, "secret-secret-secret", cfg.JWTSecret)
	assert.Equal(t, "dev", cfg.Env)
	assert.Equal(t, "info", cfg.LogLevel)
}

func TestLoad_MissingRequired(t *testing.T) {
	t.Setenv("GRPC_PORT", "")
	t.Setenv("JWT_SECRET", "")
	var cfg config.Common
	require.Error(t, config.Load(&cfg))
}

func TestLoad_KafkaList(t *testing.T) {
	t.Setenv("GRPC_PORT", "1")
	t.Setenv("JWT_SECRET", "secret-secret-secret")
	t.Setenv("KAFKA_BROKERS", "a:9092,b:9092,c:9092")

	type combined struct {
		config.Common
		config.Kafka
	}
	var cfg combined
	require.NoError(t, config.Load(&cfg))
	assert.Equal(t, []string{"a:9092", "b:9092", "c:9092"}, cfg.Brokers)
}
