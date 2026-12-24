package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestAuditFix08AStartThatSetsTheNodeToNodeListenAddressIsRefused: nodes talk on the peer port
// only, so a start that still sets the earlier node-to-node listen address, in the file or the
// environment, is refused with the fix instead of being ignored.
func TestAuditFix08AStartThatSetsTheNodeToNodeListenAddressIsRefused(t *testing.T) {
	t.Run("environment", func(t *testing.T) {
		t.Setenv("HOARDDB_TCP_INTERNODE_LISTEN", "127.0.0.1:4434")
		_, err := Load("")
		if err == nil || !strings.Contains(err.Error(), "Unset HOARDDB_TCP_INTERNODE_LISTEN") {
			t.Fatalf("Load with HOARDDB_TCP_INTERNODE_LISTEN set = %v, want a refusal that says to unset it", err)
		}
	})
	t.Run("file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte("tcp:\n  internode_listen: 127.0.0.1:4434\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Load(path)
		if err == nil || !strings.Contains(err.Error(), "tcp.internode_listen") || !strings.Contains(err.Error(), "Remove it from the configuration file") {
			t.Fatalf("Load of a file setting tcp.internode_listen = %v, want a refusal that names the key and says to remove it", err)
		}
	})
}
