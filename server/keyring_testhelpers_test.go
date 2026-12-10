package server

import (
	"crypto/rand"
	"log/slog"
)

// buildTestKeyring is a pepper keyring over one fresh random key, for the tests that exercise an
// AuthManager's own keyed checks. No node builds one: a member checks passwords under the
// cluster's password key.
func buildTestKeyring(_ string, logger *slog.Logger) (*Keyring, error) {
	keyBytes := make([]byte, 32)
	if _, err := rand.Read(keyBytes); err != nil {
		return nil, err
	}
	key := newPepperKey(keyBytes)
	keyring := &Keyring{entries: []PepperKey{key}, logger: logger}
	keyring.currentKeyLocked()
	return keyring, nil
}
