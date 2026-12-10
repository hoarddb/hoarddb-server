package server

import (
	"fmt"
	"testing"
)

// newKeyedAuthManager is an AuthManager over a real pepper keyring in a temporary data directory,
// or over keyring when the test needs two managers to share one key.
func newKeyedAuthManager(t *testing.T, keyring *Keyring) *AuthManager {
	t.Helper()
	if keyring == nil {
		var err error
		keyring, err = buildTestKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("buildTestKeyring: %v", err)
		}
	}
	return NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
}

func seedUser(t *testing.T, am *AuthManager, username string) {
	t.Helper()
	if err := am.SeedRootUser(username, "correct-horse-battery"); err != nil {
		t.Fatalf("seed %s: %v", username, err)
	}
}

// recordFor returns a copy of a user record, for tests that read the stored credential. No
// production path reads one: the exchange reads the record under its own lock.
func (am *AuthManager) recordFor(username string) (*UserRecord, error) {
	am.mu.RLock()
	defer am.mu.RUnlock()
	record, ok := am.users[username]
	if !ok {
		return nil, fmt.Errorf("read user %q: %w", username, ErrUserNotFound)
	}
	return copyRecordLocked(record), nil
}
