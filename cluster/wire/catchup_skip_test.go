package wire

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ownerWithRecordsInASkip is an owner whose log holds pair positions 1..3 and 7..8, with the log
// sequences that would have held 4..6 passed over by FastForward: what the owner's log looks like
// after a repair cut those entries.
func ownerWithRecordsInASkip(t *testing.T) *u32Node {
	t.Helper()
	owner := newU32Node(t, "owner", nil)
	owner.ownRun(u32Epoch, 1, 3)
	moved, err := owner.wal.FastForward(owner.wal.LastSequence() + 3)
	if err != nil || !moved {
		t.Fatalf("FastForward moved=%v err=%v, want the log moved past three sequences", moved, err)
	}
	owner.ownRun(u32Epoch, 7, 8)
	if err := owner.wal.SyncThrough(owner.wal.LastSequence()); err != nil {
		t.Fatalf("SyncThrough: %v", err)
	}
	return owner
}

// TestACatchUpWhoseRecordsLieInTheOwnersSkipIsAnsweredTheHorizon: the owner's log holds no record
// between the copy's position and the first one after the skip, so it answers LOG_BELOW_HORIZON,
// the answer that reseeds a copy. [BREAK: answer the first record after the skip as following]
func TestACatchUpWhoseRecordsLieInTheOwnersSkipIsAnsweredTheHorizon(t *testing.T) {
	owner := ownerWithRecordsInASkip(t)
	req := CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", Epoch: u32Epoch, From: u32Pos(u32Epoch, 4)}
	chunk, err := owner.rep.ServeCatchUp(context.Background(), req)
	if !isBelowHorizon(err) {
		t.Fatalf("a requester whose next record lies in the skip was answered err=%v with %d records (caught up=%v), want LOG_BELOW_HORIZON", err, len(chunk.Records), chunk.CaughtUp)
	}
}

// TestACopyWhoseRecordsLieInTheOwnersSkipIsReseededNotLooped: the copy end to end. Its catch-up
// ends with the Seeder asked to reset and seed the pair, or with the copy at the owner's tail; it
// never ends current-less and unchanged with the Seeder untouched, which is a loop of catch-ups.
func TestACopyWhoseRecordsLieInTheOwnersSkipIsReseededNotLooped(t *testing.T) {
	owner := ownerWithRecordsInASkip(t)
	copyNode := newU32Node(t, "copy", nil)
	for seq := uint64(1); seq <= 3; seq++ {
		copyNode.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
	}
	copyNode.catchUpFrom(owner, owner)

	err := copyNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(u32Epoch, 4), 1)
	reseeded := copyNode.seeds.count() > 0 || errors.Is(err, ErrResetAndSeed)
	atTail := copyNode.applied() == u32Pos(u32Epoch, 8)
	t.Logf("catch-up err=%v seeds=%d causes=%v applied=%s", err, copyNode.seeds.count(), copyNode.seeds.causes, copyNode.applied())
	if !reseeded && !atTail {
		t.Fatalf("the catch-up returned %v; seeds asked %d times, copy applied %s: neither reseeded nor caught up", err, copyNode.seeds.count(), copyNode.applied())
	}
}
