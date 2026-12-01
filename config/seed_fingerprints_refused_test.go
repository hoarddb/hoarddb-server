package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestAStartWithSeedFingerprintsIsRefusedNamingTheReplacement: [owner ruling 2026-11-23, Q5: a node
// is no longer started with its peers' keys, and there is one trust model, so a start that still
// sets HOARDDB_SEED_FINGERPRINTS, or seed_fingerprints in the configuration file, is refused, and the
// text names --cluster-identity and join --key-id]. Red while the start reads the list.
func TestAStartWithSeedFingerprintsIsRefusedNamingTheReplacement(t *testing.T) {
	want := []string{"HOARDDB_SEED_FINGERPRINTS", "--cluster-identity", "--key-id", "restart this node"}
	t.Run("environment", func(t *testing.T) {
		t.Setenv("HOARDDB_SEED_FINGERPRINTS", "node-b=SHA256:"+strings.Repeat("ab", 32))
		_, err := Load("")
		assertRefusalNames(t, err, want)
	})
	t.Run("configuration file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "hoarddb.yaml")
		body := "hash_ring:\n  seed_fingerprints:\n    - node-b=SHA256:" + strings.Repeat("ab", 32) + "\n"
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Load(path)
		assertRefusalNames(t, err, want)
	})
}

func assertRefusalNames(t *testing.T, err error, want []string) {
	t.Helper()
	if err == nil {
		t.Fatal("the start was not refused")
	}
	for _, text := range want {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("the refusal does not name %q: %v", text, err)
		}
	}
}
