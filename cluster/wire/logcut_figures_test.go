package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestShipTailBelowTheHorizonReadsNoEntry is T-C11: after a cut past the last record of a quiet pair
// this node owns, shipping the pair's tail (what a restart, a handoff or a returning copy asks for)
// costs one refused seek and no entry read. A shipment that read to the end of the log instead would
// make every quiet pair below the cut walk the whole log, once per pair.
// [BREAK: read the shipment through the end of the log in readShipmentChained]
func TestShipTailBelowTheHorizonReadsNoEntry(t *testing.T) {
	var counting *scanCountingLog
	owner := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		counting = &scanCountingLog{Log: cfg.Log}
		cfg.Log = counting
	})
	owner.copies = []string{"copy"}
	owner.wal.SetMaxSegmentBytes(512)
	owner.ownAppend(u32Slot, u32Pos(u32Epoch, 1), cluster.Position{})
	quietCursor := owner.wal.LastSequence()
	for slot := uint16(100); slot < 200; slot++ {
		owner.ownAppend(slot, u32Pos(u32Epoch, 1), cluster.Position{})
	}
	if err := owner.wal.Truncate(owner.wal.LastSequence() - 10); err != nil {
		t.Fatalf("cutting the log: %v", err)
	}
	first, err := owner.wal.FirstSequence()
	if err != nil {
		t.Fatal(err)
	}
	if first <= quietCursor {
		t.Fatalf("SCENARIO NOT REACHED: the log starts at sequence %d after the cut, want it past the quiet pair's record at %d", first, quietCursor)
	}
	owner.floor.Store(first)

	owner.rep.ShipTail(u32Slot, u32DB)
	for range 3 {
		if err := owner.flush(context.Background()); err != nil {
			t.Fatalf("shipping the tail of a pair below the cut: %v", err)
		}
	}
	if read, seeks := counting.entries.Load(), counting.seeks.Load(); read != 0 || seeks > 1 {
		t.Fatalf("shipping the tail of a quiet pair below the cut read %d log entries in %d seeks, want none and at most the one refused seek (the log holds %d records)",
			read, seeks, owner.wal.LastSequence()-first+1)
	}
	if sent := owner.link.sent("copy"); len(sent) != 0 {
		t.Fatalf("%d frames were sent for a pair with no record left in the log, want none", len(sent))
	}
}

// TestTheRetentionFiguresPassOverQuietPairs is T-C12: the figure a node reports about its log is the
// armed cut's own, so an idle slot no longer holds it and what the report calls reclaimable is what a
// cut removes when no copy is behind. With a seed open the figure stays and the report says why a cut
// would not run now. [BREAK: read every pair's cursor; leave Refusal empty]
func TestTheRetentionFiguresPassOverQuietPairs(t *testing.T) {
	t.Run("a single node", func(t *testing.T) {
		node, _, _ := openQuietNode(t)
		clampWrite(t, node, "cold", "first", true)
		cutSecondDatabase(t, node, "load", 120)

		report, err := node.LogRetention()
		if err != nil {
			t.Fatal(err)
		}
		if report.ReclaimableSegments == 0 && len(report.Holders) > 0 {
			t.Fatalf("the figure names %s: an idle slot holds the whole log (cut point %d, the log starts at %d)",
				describeHolder(report.Holders[0], node.databaseLabel), report.CutAt, report.Retained.FirstSequence)
		}
		if report.Refusal != "" || report.QuietPassed == 0 || report.ReclaimableSegments == 0 {
			t.Fatalf("the report is %+v, want no refusal, quiet pairs passed and segments to free", report)
		}
		line := formatLogRetention(report, node.databaseLabel)
		for _, want := range []string{"up to ", " of the log could be freed", "Run 'touch ring/CUT_LOG_ONCE' under the data directory to free it once"} {
			if !strings.Contains(line, want) {
				t.Errorf("the line %q does not say %q", line, want)
			}
		}
		for _, stale := range []string{"removes no log segment by itself", "would not run now"} {
			if strings.Contains(line, stale) {
				t.Errorf("the line %q says %q", line, stale)
			}
		}
		outcome := cutAttempt(t, node)
		if outcome.Removed != report.ReclaimableSegments || outcome.Bytes != report.ReclaimableBytes {
			t.Fatalf("the cut removed %d segments (%d bytes) and the figure said %d (%d bytes)", outcome.Removed, outcome.Bytes, report.ReclaimableSegments, report.ReclaimableBytes)
		}
	})

	t.Run("with a seed open the figure stays and the report says why no cut would run", func(t *testing.T) {
		node, _, _ := cutClusterNode(t)
		free, err := node.LogRetention()
		if err != nil {
			t.Fatal(err)
		}
		if free.Refusal != "" || free.ReclaimableSegments == 0 {
			t.Fatalf("SCENARIO NOT REACHED: before the seed the report is %+v", free)
		}
		release := cutOpenSeed(t, node)
		defer release()
		report, err := node.LogRetention()
		if err != nil {
			t.Fatal(err)
		}
		want := "log cut: not run. This node is sending 1 slot copy to other members, and they read the log from where they started. It runs by itself when they finish; 'status seeding' shows them."
		if report.Refusal != want {
			t.Errorf("Refusal = %q, want %q", report.Refusal, want)
		}
		if report.ReclaimableSegments != free.ReclaimableSegments || report.ReclaimableBytes != free.ReclaimableBytes {
			t.Errorf("with a seed open the figure is %d segments (%d bytes), %d (%d bytes) before it", report.ReclaimableSegments, report.ReclaimableBytes, free.ReclaimableSegments, free.ReclaimableBytes)
		}
		line := formatLogRetention(report, node.databaseLabel)
		for _, want := range []string{"up to ", "but a cut would not run now: This node is sending 1 slot copy"} {
			if !strings.Contains(line, want) {
				t.Errorf("the line %q does not say %q", line, want)
			}
		}
		if strings.Contains(line, "log cut: not run") || strings.Contains(line, "touch ring/CUT_LOG_ONCE") {
			t.Errorf("the line %q repeats the refusal's opening or offers a cut that would not run", line)
		}
	})
}

// TestTheLogLineOffersNoCutWhenNothingCanBeFreed: a node's first start has an empty log and no cluster
// version yet, and its boot line must not tell the operator to finalize a cluster or to arm a cut.
// [BREAK: print the refusal whenever there is one]
func TestTheLogLineOffersNoCutWhenNothingCanBeFreed(t *testing.T) {
	report := LogRetentionReport{Refusal: cutNotRun + cluster.RequireFeature(0, cluster.FeatureLogCut).Error()}
	report.Retained.Segments, report.Retained.Bytes, report.Retained.FirstSequence = 1, 24, 1
	line := formatLogRetention(report, func(uint64) string { return "app" })
	for _, stale := range []string{"would not run now", "finalize", "CUT_LOG_ONCE"} {
		if strings.Contains(line, stale) {
			t.Errorf("with nothing to free the line %q says %q", line, stale)
		}
	}
	if !strings.Contains(line, "up to 0 bytes of the log could be freed") {
		t.Errorf("the line %q does not give the figure", line)
	}
}
