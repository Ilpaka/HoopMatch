package logger_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/pkg/logger"
)

func TestNew_Dev(t *testing.T) {
	t.Parallel()
	l, err := logger.New("dev", "info")
	require.NoError(t, err)
	assert.NotNil(t, l)
}

func TestNew_Prod(t *testing.T) {
	t.Parallel()
	l, err := logger.New("prod", "warn")
	require.NoError(t, err)
	assert.NotNil(t, l)
}

func TestNew_UnknownLevelFallsBack(t *testing.T) {
	t.Parallel()
	l, err := logger.New("dev", "bogus")
	require.NoError(t, err)
	assert.NotNil(t, l)
}

func TestSync_NilSafe(t *testing.T) {
	t.Parallel()
	require.NotPanics(t, func() { logger.Sync(nil) })
}

func TestSync_NonNil(t *testing.T) {
	t.Parallel()
	l, err := logger.New("dev", "info")
	require.NoError(t, err)
	require.NotPanics(t, func() { logger.Sync(l) })
}
