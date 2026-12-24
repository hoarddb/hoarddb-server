package wire_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1177ColdTable empties node's declaration cache and reads the bucket's table, sending the read again
// on an error for up to 30 s, as a driver does with a retryable refusal.
func bug1177ColdTable(t *testing.T, node *wire.Node, db, bucket string) (machine.FieldTable, error) {
	t.Helper()
	var table machine.FieldTable
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if err = node.ForgetDeclarationsForTest(db); err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		table, err = node.TableForTest(ctx, db, bucket)
		cancel()
		if err == nil {
			return table, nil
		}
		t.Logf("cold read sent again after: %v", err)
	}
	return table, err
}

// TestBug1177ANextCopyWithoutTheAlterDoesNotVouchForItsStore (BUG-1177): RF 3. The copy ranked
// second never receives the alter's declaration write (the owner's data channel to it is cut); the owner
// and the third copy acknowledge the alter, then the owner dies and the slot moves to the lagging copy.
// It has published the alter's version, but its store lacks the field until its catch-up from the third
// copy. A cold read from any member must never cache the table without the acknowledged field, and once
// the catch-up has run every member serves it (the refusal is not forever).
//
// With cutThird the lagging copy cannot reach the third copy either, so it cannot catch up while the cut
// holds: reads are refused for the whole cut, never answered stale.
func TestBug1177ANextCopyWithoutTheAlterDoesNotVouchForItsStore(t *testing.T) {
	for _, cutThird := range []bool{false, true} {
		t.Run(fmt.Sprintf("cut_from_the_third_copy=%v", cutThird), func(t *testing.T) { bug1177NextCopyBehind(t, cutThird) })
	}
}

func bug1177NextCopyBehind(t *testing.T, cutThird bool) {
	const db = "bug1177"
	c := harness.NewCluster(t, 3, harness.Options{JoinerActivation: true, WCTimeout: 5 * time.Second, RaftTimeout: time.Second})
	ctx := context.Background()
	leaderID := c.AwaitLeader(10 * time.Second)
	leader := c.Node(leaderID)
	if _, err := leader.CreateDatabaseRF(ctx, db, 3); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	dbID := uint64(leader.State().Databases[0].ID)
	var bucket string
	var slot uint16
	var copies []string
	for i := range 5000 {
		name := fmt.Sprintf("b%d", i)
		placed, err := wire.PlacementOf(db, "_buckets", name)
		if err != nil {
			t.Fatal(err)
		}
		if ranked := leader.DeclCopiesForTest(placed, dbID); len(ranked) == 3 && ranked[0] != leaderID {
			bucket, slot, copies = name, placed, ranked
			break
		}
	}
	if bucket == "" {
		t.Fatal("no bucket name places its declaration off the leader")
	}
	owner, lagging, third := copies[0], copies[1], copies[2]
	t.Logf("leader %s; bucket %s in _buckets slot %d: owner %s, lagging next copy %s, third %s", leaderID, bucket, slot, owner, lagging, third)
	bug1180Retry(t, c, "creating the bucket", func() error {
		_, err := leader.CreateBucket(ctx, db, bucket, wire.Field{Name: "name", Type: "string"})
		return err
	})
	c.AwaitLeases(30 * time.Second)

	c.DropChannel(owner, lagging, transport.ChannelData, 1<<30)
	bug1180Retry(t, c, "the alter", func() error {
		_, err := leader.AlterBucket(ctx, db, bucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: "Email", Type: "string"}}})
		return err
	})
	if _, entries, _ := c.Node(lagging).PairDump(slot, dbID); bug1180PairHolds(entries, "Email") {
		t.Fatalf("PRECONDITION NOT REACHED: the lagging copy %s received the alter's write", lagging)
	}
	if cutThird {
		c.DropChannel(lagging, third, transport.ChannelData, 1<<30)
	}
	c.Kill(owner)
	c.Await("the declaration slot to move to "+lagging, 90*time.Second, func() bool {
		holder, ok := c.Node(third).OwnerOfSlot(slot, dbID)
		return ok && holder == lagging
	})
	for _, id := range []string{third, lagging} {
		table, err := bug1177ColdTable(t, c.Node(id), db, bucket)
		if err == nil && bug1181ID(table, "Email") == 0 {
			t.Errorf("STALE: %s cold-read bucket %s from %s, whose store lacks the acknowledged Email, and got %+v", id, bucket, lagging, table)
		}
		if err == nil && !cutThird {
			continue
		}
		if err == nil {
			t.Errorf("%s read bucket %s while %s cannot catch up, want a refusal", id, bucket, lagging)
		}
	}
	if !cutThird {
		return
	}
	c.DropChannel(lagging, third, transport.ChannelData, 0)
	for _, id := range []string{third, lagging} {
		table, err := bug1177ColdTable(t, c.Node(id), db, bucket)
		if err != nil || bug1181ID(table, "Email") == 0 {
			t.Errorf("%s after the cut healed: table %+v err %v, want the acknowledged Email", id, table, err)
		}
	}
}

// TestBug1177AColdLookupWhileARestartedOwnerCatchesUpIsNotCached (BUG-1177): RF 2. The
// declaration owner is killed, the next copy takes the slot and acknowledges an alter, and the old owner
// restarts. The slot returns to it before its catch-up has applied the alter. Cold lookups from the other
// members in that window must not cache the table without the field: 30 s after the slot came back every
// member serves it, from its cache, without another schema change.
func TestBug1177AColdLookupWhileARestartedOwnerCatchesUpIsNotCached(t *testing.T) {
	if raceDetector {
		// Under -race on four CPUs the killed owner was not given its slot back within 90 s (one run of
		// one), before any lookup: the same limit that skips BUG-1050's restart test. The non-race build
		// runs it.
		t.Skip("the restarted owner does not get its slot back within the test's 90 s under -race on four CPUs")
	}
	rig := newBug1180Rig(t)
	bug1180Retry(t, rig.c, "the first alter", func() error { return rig.addField(context.Background(), rig.leader, "Email") })
	second := make(chan error, 1)
	go func() { second <- bug1181AlterUntilInForce(rig, rig.c.Node(rig.coordinator), "Phone") }()
	rig.c.Kill(rig.owner)
	bug1181AwaitDown(t, rig, rig.coordinator, rig.owner)
	if err := <-second; err != nil {
		t.Fatalf("the alter adding Phone while %s is down: %v", rig.owner, err)
	}
	for _, id := range []string{rig.leaderID, rig.coordinator} {
		if err := rig.c.Node(id).ForgetDeclarationsForTest(bug1180DB); err != nil {
			t.Fatalf("emptying the cache of %s: %v", id, err)
		}
	}
	rig.c.Restart(rig.owner)
	rig.c.Await("the declaration slot to return to "+rig.owner, 90*time.Second, func() bool {
		holder, _ := rig.c.Node(rig.coordinator).OwnerOfSlot(rig.declSlot, rig.dbID)
		return holder == rig.owner
	})
	if _, entries, _ := rig.c.Node(rig.owner).PairDump(rig.declSlot, rig.dbID); bug1180PairHolds(entries, "Phone") {
		t.Logf("the returning owner %s already holds Phone: the window was missed, this run proves less", rig.owner)
	}
	// The first lookups land in the window; an error is a retryable refusal, a table must hold Phone.
	for _, id := range []string{rig.leaderID, rig.coordinator} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		table, err := rig.c.Node(id).TableForTest(ctx, bug1180DB, rig.bucket)
		cancel()
		if err == nil && bug1181ID(table, "Phone") == 0 {
			t.Errorf("STALE: %s cold-read bucket %s while %s caught up and got %+v, without the acknowledged Phone", id, rig.bucket, rig.owner, table)
		}
		t.Logf("first lookup on %s: Phone id %d err %v", id, bug1181ID(table, "Phone"), err)
	}
	rig.c.Await("the returning owner to hold Phone", 60*time.Second, func() bool {
		_, entries, _ := rig.c.Node(rig.owner).PairDump(rig.declSlot, rig.dbID)
		return bug1180PairHolds(entries, "Phone")
	})
	for _, id := range rig.c.Running() {
		var table machine.FieldTable
		var err error
		rig.c.Await(id+" to serve bucket "+rig.bucket, 30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			table, err = rig.c.Node(id).TableForTest(ctx, bug1180DB, rig.bucket)
			return err == nil
		})
		if bug1181ID(table, "Phone") == 0 {
			t.Errorf("STALE: %s serves %+v after the returning owner caught up, without the acknowledged Phone", id, table)
		}
	}
}
