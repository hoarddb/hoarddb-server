package server

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/ring"
)

// Join-freeze build step 8: the refusal at the door, at the fence, at the
// owner's binding check and across a forward (join-freeze spec §5, §7.1).

// switchJoinFreezeOff turns the join freeze off until the test ends: for a
// test of a line of defence behind it, which makes schema changes during a
// join on purpose (join-freeze build doc step 8, trap 5).
func switchJoinFreezeOff(t *testing.T) {
	t.Helper()
	joinFreezeOffHook.Store(true)
	t.Cleanup(func() { joinFreezeOffHook.Store(false) })
}

// keptInPlace reports whether a join leaves bucket name's replica set as it
// was, in the same order. A set the joiner is not in can still be reordered by
// the join, which moves the owner: an entry the previous owner logged before
// the join is then stranded there by design (I-10), and a replica it had not
// reached lacks it until it is re-seeded.
func keptInPlace(before, after *ring.Ring, name string) bool {
	oldSet, err := before.Replicas(placementOf(testDatabase, name).encoded, 3)
	if err != nil {
		return false
	}
	newSet, err := after.Replicas(placementOf(testDatabase, name).encoded, 3)
	return err == nil && slices.Equal(nodeIDs(oldSet), nodeIDs(newSet))
}

// TestKeptInPlaceRejectsAReorderedSet: on these addresses the
// join reorders inflight002's set without adding the joiner to it, so the
// owner moves; the bucket picked as one the join leaves where it is must not
// be such a bucket. Guard: accept any set the joiner is not in.
func TestKeptInPlaceRejectsAReorderedSet(t *testing.T) {
	founders := []string{"127.0.0.1:30196", "127.0.0.1:30197", "127.0.0.1:30198"}
	joiner := "127.0.0.1:30199"
	before := ringOfIDs(t, founders...)
	after := ringOfIDs(t, append(slices.Clone(founders), joiner)...)
	if ownerOn(before, "inflight002") == ownerOn(after, "inflight002") {
		t.Fatal("test setup: the join does not move inflight002's owner on these addresses")
	}
	if keptInPlace(before, after, "inflight002") {
		t.Error("inflight002, whose owner the join moves, was taken for a bucket the join leaves where it is")
	}
}
