package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-1332: a one-shot declaration read is made by a caller that holds a pair's lock (the boot replay,
// the apply, check 6a). When the slot of the document is this node's own and the document is not in
// its store, the read asks whether the miss is final, and that question took the Handoff's lock
// (PairOwnership.Acquire -> Handoff.RestartHold, ReadGate.MissCause -> Handoff.Demand), which the
// Handoff holds while it takes pair locks. A HANDOFF_REQ for the pair being replayed then closed the
// cycle and the node stopped for good: every data-channel handler, the lease and the replay behind
// one mutex.

// bug1332GhostID is a bucket id no document names, whose reverse-index document would live in a slot
// of database u30iDB that is neither of the two the fixture uses.
func bug1332GhostID(t *testing.T, g *gateNode) (ghost uint64, slot uint16) {
	t.Helper()
	for id := uint64(7_000_000_001); id < 7_000_100_000; id++ {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], id)
		encoded, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		slot := storage.SlotOf(storage.PlacementKey(u30iDB, systemBucketName, encoded))
		if slot != g.slot && slot != g.calmSlot {
			return id, slot
		}
	}
	t.Fatal("no bucket id has its reverse-index document outside the fixture's slots")
	return 0, 0
}

// bug1332AwaitDatabase waits until the restarted node has applied the state that holds the fixture's
// database: before it, a declaration read is refused at its route and never reaches the store.
func bug1332AwaitDatabase(t *testing.T, g *gateNode) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, applied := g.node.topology.Database(g.db); applied && g.node.handoffSettled() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the restarted node did not apply the state that holds the fixture's database within 30 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// bug1332ReadInSection runs the one-shot read of ghost inside the section of the fixture's calm pair,
// which is where a boot replay or an apply runs it, and sends its error.
func bug1332ReadInSection(g *gateNode, ghost uint64) <-chan error {
	answered := make(chan error, 1)
	go func() {
		g.node.pairs.With(g.calmSlot, g.calmDB, func(*cluster.Pair) {
			_, err := g.node.schema.ReadOnce(context.Background(), g.db, ghost)
			answered <- err
		})
	}()
	return answered
}

// TestAOneShotReadInsideAPairSectionNeverWaitsForTheHandoffLock: with the Handoff's lock held, as it is
// while the Handoff works through a HANDOFF_REQ or a tick and waits for a pair's lock, a one-shot read
// of a document this node's own store lacks still returns. Before the fix it waited for that lock
// while holding the pair's, which is the second half of the cycle.
func TestAOneShotReadInsideAPairSectionNeverWaitsForTheHandoffLock(t *testing.T) {
	g := newGateNode(t)
	ghost, _ := bug1332GhostID(t, g)
	bug1332AwaitDatabase(t, g)

	g.node.handoff.mu.Lock()
	answered := bug1332ReadInSection(g, ghost)
	var err error
	select {
	case err = <-answered:
		g.node.handoff.mu.Unlock()
	case <-time.After(5 * time.Second):
		g.node.handoff.mu.Unlock()
		<-answered
		t.Fatal("a one-shot declaration read inside a pair's section waited for the Handoff's lock: " +
			"the Handoff takes pair locks under that lock, so the two wait for each other for good")
	}
	// The slot's pair was never touched since the restart, so nothing proves the miss final yet.
	if err == nil || !errors.Is(err, ErrDeclUnavailable) || errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("the read of an untouched slot answered %v, want a declaration-unavailable refusal that is not a final miss", err)
	}
}

// TestAOneShotReadInsideAPairSectionStillLearnsAFinalMiss: the first touch of the document's pair, which
// the read may not make under a pair lock, is made right after it, outside every pair lock, so a
// repeated read ends with the final miss. Without that the record of a dropped bucket would wait
// for good in a boot replay, whose proof of the drop needs the final miss.
func TestAOneShotReadInsideAPairSectionStillLearnsAFinalMiss(t *testing.T) {
	g := newGateNode(t)
	ghost, _ := bug1332GhostID(t, g)
	bug1332AwaitDatabase(t, g)
	deadline := time.Now().Add(20 * time.Second)
	for {
		var err error
		select {
		case err = <-bug1332ReadInSection(g, ghost):
		case <-time.After(10 * time.Second):
			t.Fatal("a one-shot declaration read inside a pair's section did not return within 10 s")
		}
		if errors.Is(err, ErrBucketNotFound) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("20 s of one-shot reads of a bucket id nothing names never ended with a final miss; the last answer was: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
