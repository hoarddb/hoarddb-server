package server

import (
	"math"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestRingNodeConfigCarriesNearestMaxElements guards the carry from the file
// setting to the node: a server that drops the value would leave every node at
// the 100000 default whatever the operator set.
func TestRingNodeConfigCarriesNearestMaxElements(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Query.NearestMaxElements = 7
	if got := ringNodeConfig(cfg).NearestMaxElements; got != 7 {
		t.Errorf("ringNodeConfig.NearestMaxElements = %d, want 7", got)
	}
}

// TestTheRingNodeCarriesTheLogPolicy: ringNodeConfig hands the two retention settings to the node, so the node
// runs the automatic log retention (BUG-0829).
func TestTheRingNodeCarriesTheLogPolicy(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Replication.RetainedLogSeconds = 90
	cfg.Replication.LogMaxBytes = 300 << 20
	got := ringNodeConfig(cfg).LogPolicy
	if got == nil || got.Window != 90*time.Second || got.MaxBytes != 300<<20 {
		t.Fatalf("ringNodeConfig(...).LogPolicy = %+v, want a 90 s window and a 300 MiB cap", got)
	}
}

// TestAHugeRetainedLogWindowKeepsTheWholeLog: seconds past what a time.Duration holds must saturate. A wrapped
// negative window reads as unbounded in LogPolicy, so the pass would remove the most it may instead of keeping
// everything, the opposite of what an operator who sets a huge value asked for.
func TestAHugeRetainedLogWindowKeepsTheWholeLog(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Replication.RetainedLogSeconds = math.MaxInt64 / 2
	got := ringNodeConfig(cfg).LogPolicy
	if got == nil || got.Window <= 0 {
		t.Fatalf("ringNodeConfig(...).LogPolicy = %+v, want a positive window (saturated), not a wrapped negative one", got)
	}
}
