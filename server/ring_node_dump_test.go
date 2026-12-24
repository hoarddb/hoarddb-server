package server

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestRingNodeConfigCarriesDumpSnapshotSettings guards the carry from the query settings to the
// node's dump snapshot bounds.
func TestRingNodeConfigCarriesDumpSnapshotSettings(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Query.DumpSnapshotsMax = 9
	cfg.Query.DumpSnapshotMaxAgeSeconds = 120
	cfg.Query.DumpSnapshotIdleSeconds = 30
	cfg.Query.DumpSnapshotMaxWrites = 50000
	got := ringNodeConfig(cfg).DumpSnapshots
	if got.Max != 9 || got.MaxAge != 120*time.Second || got.Idle != 30*time.Second || got.MaxWrites != 50000 {
		t.Errorf("ringNodeConfig(...).DumpSnapshots = %+v, want max 9, max age 120 s, idle 30 s, max writes 50000", got)
	}
}
