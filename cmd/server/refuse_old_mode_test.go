package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestTheOldReplicatedModeIsRefusedBeforeAnythingIsWritten: a start whose environment still
// selects the earlier replicated mode is refused while main loads its configuration, before the
// data directory exists, and the text names the setting and the ring fix. Break: drop the refusal
// from config.Validate, which is what Load runs.
func TestTheOldReplicatedModeIsRefusedBeforeAnythingIsWritten(t *testing.T) {
	cases := []struct {
		header   string
		env      string
		value    string
		wantName string
	}{
		{"replication factor 2", "HOARDDB_REPLICATION_FACTOR", "2", "HOARDDB_REPLICATION_FACTOR=2"},
		{"replication factor", "HOARDDB_REPLICATION_FACTOR", "3", "HOARDDB_REPLICATION_FACTOR=3"},
		{"seed nodes", "HOARDDB_SEED_NODES", "node1@127.0.0.1:4433", "HOARDDB_SEED_NODES"},
	}
	for _, tc := range cases {
		t.Run(tc.header, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			t.Setenv("HOARDDB_DATA_DIR", dataDir)
			t.Setenv(tc.env, tc.value)

			// main's first step: the configuration, before any server, listener or file.
			_, err := config.Load("")
			if err == nil {
				t.Fatal("config.Load accepted a setting that selects the old replicated mode, so the start would begin")
			}
			for _, want := range []string{tc.wantName, "old replicated mode", "HOARDDB_CLUSTER_ENABLED=true"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
			if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
				t.Errorf("the refusal left %s behind: %v", dataDir, statErr)
			}
		})
	}
}
