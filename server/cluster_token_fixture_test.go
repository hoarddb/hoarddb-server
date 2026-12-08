package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// No node of this build writes a cluster.token. The functions here write the
// file an earlier build left, so the tests of what a start does with a
// leftover one have a file to start on.

// GenerateClusterToken is a random 32-byte token as a 64-character hex string.
func GenerateClusterToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate random bytes: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// SaveClusterToken writes token to {dir}/cluster.token as an earlier build
// that did not seal its credential files did.
func SaveClusterToken(dir string, token ClusterToken) error {
	return CredentialKeys{}.SaveClusterToken(dir, token)
}

// SaveClusterToken writes token to {dir}/cluster.token as JSON, sealed under
// the node master when k seals the node's credentials.
func (k CredentialKeys) SaveClusterToken(dir string, token ClusterToken) error {
	contents, err := json.MarshalIndent(token, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cluster token: %w", err)
	}
	if err := k.writeCredential(dir, clusterTokenCredential, contents); err != nil {
		return fmt.Errorf("write cluster token: %w", err)
	}
	return nil
}
