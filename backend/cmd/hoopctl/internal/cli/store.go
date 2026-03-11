package cli

import (
	"os"
	"path/filepath"
	"strings"
)

func defaultTokenFile() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ".hoopctl_token"
	}
	return filepath.Join(home, ".hoopmatch", "credentials")
}

// TokenStore persists access tokens to a single file.
type TokenStore struct {
	Path string
}

// Read returns the persisted token or an empty string.
func (s TokenStore) Read() (string, error) {
	b, err := os.ReadFile(s.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// Write persists the token, creating the parent directory if needed.
func (s TokenStore) Write(token string) error {
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(s.Path, []byte(token), 0o600)
}

// Clear removes the persisted token, if any.
func (s TokenStore) Clear() error {
	if err := os.Remove(s.Path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
