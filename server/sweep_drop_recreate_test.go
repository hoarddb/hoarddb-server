package server

import (
	"testing"
)

// TestAnAttachOfTheDroppedIncarnationKeepsTheDropNote: the note of a drop of
// bucket id 7 stands when a bucket with the same id attaches (the same
// incarnation attached again), and comes off when another id attaches.
// Guard: take the note off on any attach, without comparing ids
// (noteAttachedInRound).
func TestAnAttachOfTheDroppedIncarnationKeepsTheDropNote(t *testing.T) {
	cluster := &Cluster{}
	name := heldBucket{database: "app", bucket: "events"}
	cluster.beginRound(sweepRound{})
	cluster.noteDroppedInRound(name, 7)

	cluster.noteAttachedInRound(name, 7)
	if _, standing := cluster.droppedInRound[name]; !standing {
		t.Error("an attach of the dropped incarnation's own id took the drop note off")
	}
	cluster.noteAttachedInRound(name, 8)
	if _, standing := cluster.droppedInRound[name]; standing {
		t.Error("an attach of another incarnation left the drop note standing")
	}
}
