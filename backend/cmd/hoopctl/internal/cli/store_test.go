package cli_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ilyapanov/hoopmatch/backend/cmd/hoopctl/internal/cli"
)

func TestTokenStore_RoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := cli.TokenStore{Path: filepath.Join(dir, "tok")}

	got, err := s.Read()
	require.NoError(t, err)
	assert.Empty(t, got)

	require.NoError(t, s.Write("abc"))
	got, err = s.Read()
	require.NoError(t, err)
	assert.Equal(t, "abc", got)

	require.NoError(t, s.Clear())
	got, err = s.Read()
	require.NoError(t, err)
	assert.Empty(t, got)
}
