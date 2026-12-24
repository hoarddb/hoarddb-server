package wire

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-1333: the expiry sweep verifies a stale entry a second time under the entry's pair lock before it
// drops it. That look read the bucket's declaration from the ring when a schema change had been
// published since the first one: a read that takes the lock of the declaration's own pair, which hangs
// for good when the document lives in that very slot, and the Handoff's lock, which the Handoff holds
// while it takes pair locks (the inversion of BUG-1332).

// bug1333Limit is how long a pass over one entry may take before the test calls it stuck. It is above
// schemaFetchWait, so a pass that only waited for a read that fails is not mistaken for one that hangs.
const bug1333Limit = schemaFetchWait + 5*time.Second

// bug1333Rig is a node with bucket User, whose expiry was declared and dropped again, and one document
// of it whose expiry entry is therefore stale.
type bug1333Rig struct {
	t        *testing.T
	node     *Node
	dbID     uint64
	bucketID uint64
	declSlot uint16
	docSlot  uint16
}

// newBug1333Rig stores the document in the slot of User's declaration when sameSlot is set, and in
// another slot otherwise.
func newBug1333Rig(t *testing.T, node *Node, sameSlot bool) *bug1333Rig {
	t.Helper()
	ctx := context.Background()
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	encodedName, err := store.EncodeComponent("User")
	if err != nil {
		t.Fatal(err)
	}
	r := &bug1333Rig{t: t, node: node, dbID: dbID, declSlot: storage.SlotOf(storage.PlacementKey(u30iDB, systemBucketName, encodedName))}
	id := r.documentID(sameSlot)
	r.alter(AlterChange{Add: []FieldEntry{{Name: "ExpiresAt", Type: "datetime"}}})
	r.alter(AlterChange{SetExpire: "ExpiresAt"})
	doc := bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "Ada"}, {Key: "ExpiresAt", Value: primitive.NewDateTimeFromTime(time.Now().Add(-time.Minute))}}
	if _, err := node.Insert(ctx, u30iDB, "User", doc); err != nil {
		t.Fatalf("inserting the document: %v", err)
	}
	r.alter(AlterChange{DropExpire: true})
	ref, err := node.bucket(ctx, u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	r.bucketID = ref.entry.Decl.BucketID
	if entries := expiryQueue(t, node.kv); len(entries) != 1 || entries[0].Slot != r.docSlot {
		t.Fatalf("expiry entries %+v, want the one of the document in slot %d", entries, r.docSlot)
	}
	return r
}

func (r *bug1333Rig) documentID(sameSlot bool) string {
	r.t.Helper()
	for i := range 1_000_000 {
		id := fmt.Sprintf("u%d", i)
		slot, err := PlacementOf(u30iDB, "User", id)
		if err != nil {
			r.t.Fatal(err)
		}
		if (slot == r.declSlot) == sameSlot {
			r.docSlot = slot
			return id
		}
	}
	r.t.Fatal("no document id lands in the wanted slot")
	return ""
}

func (r *bug1333Rig) alter(change AlterChange) {
	r.t.Helper()
	if _, err := r.node.AlterBucket(context.Background(), u30iDB, "User", change); err != nil {
		r.t.Fatalf("alter %+v: %v", change, err)
	}
}

// bumpBetweenLooks publishes a schema change after the first look at the entry, once, so the cached
// declaration is stale at the look under the pair lock; then it runs also.
func (r *bug1333Rig) bumpBetweenLooks(also func()) {
	r.node.expiry.afterVerify = func() {
		r.node.expiry.afterVerify = nil
		from := r.node.topology.Published(r.dbID)
		if err := r.node.BumpSchema(context.Background(), r.dbID, from, from+1, cluster.BumpNote{}); err != nil {
			r.t.Errorf("publishing a schema change: %v", err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for !r.node.schema.View(r.dbID, r.bucketID).Stale {
			if time.Now().After(deadline) {
				r.t.Error("the cached declaration is not stale after the schema change")
				break
			}
			time.Sleep(time.Millisecond)
		}
		if also != nil {
			also()
		}
	}
}

type bug1333Pass struct {
	result ExpiryPassResult
	err    error
}

func (r *bug1333Rig) pass() <-chan bug1333Pass {
	ended := make(chan bug1333Pass, 1)
	go func() {
		result, err := r.node.expiry.Pass(context.Background(), 10)
		ended <- bug1333Pass{result: result, err: err}
	}()
	return ended
}

// leavesThenDrops checks that the pass kept the entry it could not prove stale under the lock, and
// that the next pass, which reads the declaration outside the lock, drops it.
func (r *bug1333Rig) leavesThenDrops(first bug1333Pass) {
	r.t.Helper()
	if first.err != nil || first.result.Dropped != 0 || first.result.Skipped != 1 {
		r.t.Fatalf("pass = %+v, %v, want the entry left for the next pass", first.result, first.err)
	}
	if entries := expiryQueue(r.t, r.node.kv); len(entries) != 1 {
		r.t.Fatalf("expiry entries %+v after the pass, want the one entry kept", entries)
	}
	select {
	case next := <-r.pass():
		if next.err != nil || next.result.Dropped != 1 {
			r.t.Fatalf("the next pass = %+v, %v, want the stale entry dropped", next.result, next.err)
		}
	case <-time.After(bug1333Limit):
		r.t.Fatal("the next pass did not end")
	}
}

// TestTheExpirySweepNeverWaitsForThePairItHolds: the document lives in the slot of its own bucket's
// declaration, and a schema change is published between the sweep's two looks. Before the fix the look
// under the pair lock asked for the declaration, whose vouched read takes the same lock again.
func TestTheExpirySweepNeverWaitsForThePairItHolds(t *testing.T) {
	node, _ := u30iFresh(t)
	r := newBug1333Rig(t, node, true)
	r.bumpBetweenLooks(nil)
	select {
	case first := <-r.pass():
		r.leavesThenDrops(first)
	case <-time.After(bug1333Limit):
		// The node cannot be closed any more, and its Close in the cleanup would hide this report
		// behind the test binary's timeout.
		panic("the expiry sweep waits for good for the pair lock it holds: it read the bucket's declaration under it")
	}
}

// TestTheExpirySweepNeverWaitsForTheHandoffLockUnderAPairLock: the declaration's pair is held on this
// node, as it is after a handoff to it, so a read of the declaration raises the pair's demand under
// the Handoff's lock. That lock is held here, as it is by a Handoff step that waits for a pair's lock.
func TestTheExpirySweepNeverWaitsForTheHandoffLockUnderAPairLock(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	s0Schema(t, node)
	r := newBug1333Rig(t, node, false)
	var before uint8
	r.bumpBetweenLooks(func() {
		node.pairs.With(r.declSlot, r.dbID, func(pair *cluster.Pair) {
			before = pair.Flags
			pair.Flags = flagAwaiting
		})
		node.handoff.mu.Lock()
	})
	ended := r.pass()
	var first bug1333Pass
	stuck := false
	select {
	case first = <-ended:
		node.handoff.mu.Unlock()
	case <-time.After(bug1333Limit):
		stuck = true
		node.handoff.mu.Unlock()
		<-ended
	}
	node.pairs.With(r.declSlot, r.dbID, func(pair *cluster.Pair) { pair.Flags = before })
	if stuck {
		t.Fatal("the expiry sweep waited for the Handoff's lock while it held a pair's lock: " +
			"the Handoff takes pair locks under that lock, so the two wait for each other for good")
	}
	r.leavesThenDrops(first)
}
