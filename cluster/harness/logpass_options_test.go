package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestTheSeededSchedulesAndFaultMatrixRunWithTheLogPass is BUG-0829: the seeded schedules and the fault
// matrix run with the automatic log-retention pass on, at a small window and cap on small segments, so those
// faults exercise the pass. The nil policy still means no pass, which cluster/wire tests.
func TestTheSeededSchedulesAndFaultMatrixRunWithTheLogPass(t *testing.T) {
	t.Setenv("HOARDDB_HARNESS_FAULT", "1")
	checkPolicy := func(t *testing.T, name string, got *wire.LogPolicy) {
		t.Helper()
		if got == nil {
			t.Fatalf("%s: LogPolicy is nil, want the automatic log-retention pass on", name)
		}
		if got.Window <= 0 || got.Window > 10*time.Second {
			t.Errorf("%s: window is %s, want a small positive window (at most 10s)", name, got.Window)
		}
		if got.MaxBytes <= 0 || got.MaxBytes > 256<<10 {
			t.Errorf("%s: cap is %d bytes, want a small positive cap (at most 256 KiB)", name, got.MaxBytes)
		}
	}

	t.Run("seeded schedules", func(t *testing.T) {
		opts := scheduleClusterOptions()
		checkPolicy(t, "scheduleClusterOptions", opts.LogPolicy)
		if opts.RetentionCheck <= 0 || opts.RetentionCheck > time.Second {
			t.Errorf("scheduleClusterOptions: retention tick is %s, want a short positive tick (at most 1s)", opts.RetentionCheck)
		}
		if opts.LogSegmentBytes <= 0 || opts.LogSegmentBytes > 64<<10 {
			t.Errorf("scheduleClusterOptions: log segment is %d bytes, want small positive segments (at most 64 KiB)", opts.LogSegmentBytes)
		}
	})

	checkNode := func(t *testing.T, name string, c *harness.Cluster) {
		t.Helper()
		report, err := c.Node("n1").LogRetention()
		if err != nil {
			t.Fatalf("%s: reading n1's retention view: %v", name, err)
		}
		checkPolicy(t, name, report.Policy)
	}

	t.Run("three-voter rows", func(t *testing.T) {
		checkNode(t, "h3Setup", h3Setup(t, harness.P0, harness.Options{}))
	})
	t.Run("five-voter rows", func(t *testing.T) {
		checkNode(t, "fiveSetup", fiveSetup(t, harness.P0))
	})
}
