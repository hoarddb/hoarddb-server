package server

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// BUG-0104, owner ruling 2026-10-14 (fail closed): a node at or above the disk
// high-water mark never lands a bucket it does not already hold, whatever
// asked for the copy, and it still adopts every membership epoch. The disk is
// reported through the node's own probe set (setCapacityProbes); no real disk
// fills.

// TestThePullGuardFailsOpenWhereItCannotMeasure is refuseLandingOnFullDisk's
// promise: a mark of 0 and a filesystem that cannot be read both let a pull
// through, while the same 99% reading above a mark of 85 refuses it.
func TestThePullGuardFailsOpenWhereItCannotMeasure(t *testing.T) {
	tc := newTestCluster(t, 1, 1)
	defer tc.stop()
	node := tc.nodes[0].server.core
	unreadable := func(string) (diskStat, error) { return diskStat{}, errors.New("test: statfs failed") }
	for _, tt := range []struct {
		name     string
		markPct  int
		statfs   func(string) (diskStat, error)
		wantFull bool
	}{
		{"mark 85 and a 99% disk refuses", 85, fixedDisk(diskFixture(99)), true},
		{"mark 0 and a 99% disk lands", 0, fixedDisk(diskFixture(99)), false},
		{"mark 85 and an unreadable disk lands", 85, unreadable, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node.config.Server.DiskHighWaterPct = tt.markPct
			setCapacityProbes(t, node, func(p *capacityProbes) { p.diskStatfs = tt.statfs })
			err := node.cluster.refuseLandingOnFullDisk(testDatabase, testBucket)
			if got := errors.Is(err, ErrMemberDiskFull); got != tt.wantFull {
				t.Errorf("refuseLandingOnFullDisk = %v, want a disk-full refusal: %v", err, tt.wantFull)
			}
		})
	}
}

// TestRefusedPullsWarnOncePerInterval: refusals inside one reclaimWarnInterval
// write one WARN, and the first refusal of the next interval writes another
// that carries the count since the first. The guard reads time.Now, so the
// test moves the interval by rewinding diskRefusalWarnedAt.
func TestRefusedPullsWarnOncePerInterval(t *testing.T) {
	warnings := &syncBuffer{}
	tc := newTestClusterTuned(t, 1, 1, nil, func(_ int, c *Cluster) {
		c.logger = slog.New(slog.NewTextHandler(warnings, &slog.HandlerOptions{Level: slog.LevelWarn}))
	})
	defer tc.stop()
	node := tc.nodes[0].server.core
	setCapacityProbes(t, node, func(p *capacityProbes) { p.diskStatfs = fixedDisk(diskFixture(99)) })

	refuse := func(times int) {
		for range times {
			if err := node.cluster.refuseLandingOnFullDisk(testDatabase, testBucket); !errors.Is(err, ErrMemberDiskFull) {
				t.Fatalf("refusal = %v, want ErrMemberDiskFull", err)
			}
		}
	}
	refuse(5)
	if got := strings.Count(warnings.String(), "refused to copy a bucket in"); got != 1 || !strings.Contains(warnings.String(), "refused_since_last_warning=1 ") {
		t.Fatalf("5 refusals in one interval wrote %d WARNs, want 1 carrying a count of 1:\n%s", got, warnings.String())
	}
	node.cluster.diskRefusalWarnedAt.Store(time.Now().Add(-2 * reclaimWarnInterval).UnixNano())
	refuse(1)
	if got := strings.Count(warnings.String(), "refused to copy a bucket in"); got != 2 || !strings.Contains(warnings.String(), "refused_since_last_warning=5 ") {
		t.Errorf("the next interval's first refusal wrote %d WARNs in all, want 2, the second carrying the other 5:\n%s", got, warnings.String())
	}
}

// BUG-0551, owner ruling 2026-10-14 (keep the copy): a node above the mark
// checks the disk guard before it releases a copy it means to replace, so a
// refused pull leaves the node exactly as it was.
