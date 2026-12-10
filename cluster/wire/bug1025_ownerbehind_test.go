package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1025: a write forwarded by a member that has applied a schema bump this owner has not
// applied yet carries a schema_version_seen above the owner's published version. The fence
// refuses that as SCHEMA_NOT_CURRENT with the text "the bucket's own table moved, so retrying
// will not help", for a bucket nobody altered. The owner is only behind by one commit-apply
// lag, so it waits for its own published version to reach the forwarder's and decides then.

func forwardedAhead(fx *fixture, id string) WriteRequest {
	req := fx.request(testSlot, id)
	req.FromNode, req.FrameEpoch = true, testEpoch
	req.Op.SchemaVersionSeen = testSeen + 1 // the forwarder applied a bump of another bucket
	return req
}

// TestAForwardedWriteAheadOfTheOwnersSchemaWaitsForTheOwnerToApply: the owner applies the bump
// a moment after the write arrives, and the write is ordered.
func TestAForwardedWriteAheadOfTheOwnersSchemaWaitsForTheOwnerToApply(t *testing.T) {
	fx := newFixture(t)
	fx.schema.beforeView = func(n int, s *fakeSchema) {
		if n == 4 { // after the admission and the first few polls
			s.published++
		}
	}
	answer, err := fx.w.Write(t.Context(), forwardedAhead(fx, "p1"))
	if err != nil {
		t.Fatalf("a forwarded write ahead of this owner's schema by one apply was refused: %v", err)
	}
	if answer.Pos.Seq != 1 || len(fx.logged()) != 1 {
		t.Fatalf("position %s, %d log entries, want 1:1", answer.Pos, len(fx.logged()))
	}
}

// TestAForwardedWriteAheadOfAnOwnerThatNeverAppliesIsRefusedAfterTheBound: an owner that does
// not catch up inside ownerBehindWait refuses and orders nothing, as the fence always has.
func TestAForwardedWriteAheadOfAnOwnerThatNeverAppliesIsRefusedAfterTheBound(t *testing.T) {
	fx := newFixture(t)
	previous := ownerBehindWait
	ownerBehindWait = 30 * time.Millisecond
	t.Cleanup(func() { ownerBehindWait = previous })
	started := time.Now()
	_, err := fx.w.Write(t.Context(), forwardedAhead(fx, "p1"))
	if err == nil || codeOf(t, err) != cluster.CodeSchemaNotCurrent {
		t.Fatalf("err = %v, want SCHEMA_NOT_CURRENT when the owner never catches up", err)
	}
	if waited := time.Since(started); waited < ownerBehindWait {
		t.Fatalf("refused after %s, before the %s bound", waited, ownerBehindWait)
	}
	if len(fx.logged()) != 0 {
		t.Fatal("the refused write reached the log")
	}
}
