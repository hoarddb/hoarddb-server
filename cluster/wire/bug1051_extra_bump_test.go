package wire

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// bug1051RetireRecords counts this node's retired-field records for one field id.
func bug1051RetireRecords(t *testing.T, node *Node, fieldID uint16) int {
	t.Helper()
	prefix := storage.NodeKey(storage.NSReclaim, []byte{reclaimRetireKind})
	snapshot := node.kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
	defer iter.Close()
	records := 0
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		if record, err := DecodeRetireKey(iter.Key()); err == nil && record.FieldID == fieldID {
			records++
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("reading the retired-field records: %v", err)
	}
	return records
}

// bug1051HoldSweep keeps the node's background sweep from working records until the test ends.
// A committed note writes its records on the apply path whatever the loop does, and the loop
// deletes a record once it has swept it, so a test that counts records right after an alter
// holds the loop first. Drain, which a test calls itself, is not held.
func bug1051HoldSweep(t *testing.T, node *Node) {
	t.Helper()
	node.retire.loopMu.Lock()
	t.Cleanup(node.retire.loopMu.Unlock)
}

// TestAMemberAheadOfTheOwnerRefetchesOnceTheAlterIsAcknowledged (BUG-1051, bounding BUG-1050):
// the order of BUG-1050's test. A member one bump ahead of the owner reads the declaration at the
// version the owner then writes the pending table at, and another bucket's bump takes that version.
// Before the vouched read the member cached that entry and served it until the alter's extra bump;
// now its first read is refused, because the owner has not published the member's version, so it
// holds no entry at all. Once the alter is acknowledged the database's version has moved past the
// version it asked at, so the member reads again and serves the new table.
func TestAMemberAheadOfTheOwnerRefetchesOnceTheAlterIsAcknowledged(t *testing.T) {
	previous := vouchWait
	vouchWait = 30 * time.Millisecond
	t.Cleanup(func() { vouchWait = previous })

	r := newU40Rig(t)
	ctx := context.Background()
	ownerAt := r.node.topology.Published(r.dbID)

	// The member is one bump ahead of the owner until the owner catches up, then level with it.
	memberAt := func(dbID uint64) int64 { return max(ownerAt+1, r.node.topology.Published(dbID)) }
	memberConfig := r.node.fetcher.cfg
	memberConfig.Published = memberAt
	member := NewFetcher(memberConfig)
	if _, err := member.Lookup(ctx, r.dbID, "User", ownerAt+1); !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("the member's first read of the declaration from an owner one bump behind: %v, want DECL_UNAVAILABLE", err)
	}
	earlyTag := ownerAt + 1

	late := &bug1051Bumper{node: r.node}
	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, late
	config.Sleep = func(context.Context, time.Duration) error { return nil }
	acknowledged, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", u40Add("Email", "string"))
	if err != nil {
		t.Fatalf("the alter: %v", err)
	}
	if !u40Has(acknowledged, "Email") {
		t.Fatalf("the alter was acknowledged with a table that lacks Email: %+v", acknowledged.Entries)
	}
	if len(late.refused) == 0 {
		t.Fatalf("the alter's own bump was not refused after %d bump calls: the test needs another bucket's bump to take the version", late.calls)
	}

	// The alter's acknowledgement has returned: from here on the old table must not be served.
	published := memberAt(r.dbID)
	if published <= earlyTag {
		t.Fatalf("the alter was acknowledged at published version %d, the version the member first asked at (%d): no bump followed the table, so nothing makes the member read again",
			published, earlyTag)
	}
	served, err := member.Lookup(ctx, r.dbID, "User", published)
	if err != nil {
		t.Fatalf("the member's read after the alter: %v", err)
	}
	if inForce, version := machine.EffectiveTable(served.Decl, published); !u40Has(inForce, "Email") {
		t.Fatalf("the member at published version %d serves bucket User under the table of version %d, without Email, after the alter that added Email was acknowledged (entry tagged %d)",
			published, version, served.Seen)
	}
}

var errBug1051Died = errors.New("the coordinator died here")

// bug1051DyingBumper is the coordinator dying after its table took effect and before any bump
// of its own: another bucket's bump commits, and the alter's own is never sent.
type bug1051DyingBumper struct{ node *Node }

func (b *bug1051DyingBumper) BumpSchema(ctx context.Context, dbID uint64, from, to int64, _ cluster.BumpNote) error {
	if err := b.node.BumpSchema(ctx, dbID, from, to, cluster.BumpNote{}); err != nil {
		return err
	}
	return errBug1051Died
}

// TestARepeatOfAnAlterThatDiedBeforeItsBumpAnnouncesTheFieldItDropped (BUG-1051): the alter's
// table is put in force by another bucket's bump and the coordinator dies before it commits a
// bump of its own. Running the same alter again finds nothing to change; it must still commit
// a bump that carries the dropped field's id, or the retry the error text asks for closes nothing.
func TestARepeatOfAnAlterThatDiedBeforeItsBumpAnnouncesTheFieldItDropped(t *testing.T) {
	r := newU40Rig(t)
	bug1051HoldSweep(t, r.node)
	ctx := context.Background()
	var city uint16
	for _, entry := range r.declaration().Fields.Entries {
		if entry.Name == "City" {
			city = entry.ID
		}
	}
	if city == 0 {
		t.Fatal("the fixture's bucket User declares no field City")
	}
	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, &bug1051DyingBumper{node: r.node}
	config.Sleep = func(context.Context, time.Duration) error { return nil }
	if _, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"City"}}); !errors.Is(err, errBug1051Died) {
		t.Fatalf("the first alter returned %v, want the death at its bump", err)
	}
	inForce, _ := machine.EffectiveTable(r.declaration(), r.node.topology.Published(r.dbID))
	if u40Has(inForce, "City") {
		t.Fatal("City is still declared after the other bucket's bump: the test needs the dead alter's table in force")
	}
	if got := bug1051RetireRecords(t, r.node, city); got != 0 {
		t.Fatalf("%d retired-field records before the repeat, want none: no note was committed yet", got)
	}
	before := r.node.topology.Published(r.dbID)

	repeat := &bug1051Bumper{node: r.node, calls: 1} // past the call that lets another bump in
	config.Bumper = repeat
	table, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"City"}})
	if err != nil {
		t.Fatalf("the repeat: %v", err)
	}
	if u40Has(table, "City") {
		t.Fatalf("the repeat answered a table that declares City: %+v", table.Entries)
	}
	announced := slices.ContainsFunc(repeat.committed, func(note cluster.BumpNote) bool { return slices.Contains(note.Retired, city) })
	records := bug1051RetireRecords(t, r.node, city)
	if !announced || records == 0 {
		t.Fatalf("the repeat of the alter that dropped City (field id %d) committed notes %+v (announced %v) and the node holds %d retired-field records: the retry closed nothing",
			city, repeat.committed, announced, records)
	}
	if got := r.node.topology.Published(r.dbID); got != before+1 {
		t.Fatalf("published went from %d to %d on the repeat, want one bump", before, got)
	}
}

// TestADropWhoseVersionAnotherBumpTookAnnouncesTheBucket (BUG-1051, the drop half): the drop's
// marker is published by another bucket's bump and the drop's own bump is refused. The note
// that tells every other node to sweep the bucket must still be committed.
func TestADropWhoseVersionAnotherBumpTookAnnouncesTheBucket(t *testing.T) {
	rig := newU42Rig(t)
	bumper := &bug1051Bumper{node: rig.node}
	config := rig.node.dropper.cfg
	config.Sender, config.Bumper = rig.sender, bumper
	if err := NewDropBucket(config).Run(context.Background(), rig.dbID, "User"); err != nil {
		t.Fatalf("the drop: %v", err)
	}
	if len(bumper.refused) == 0 {
		t.Fatalf("the drop's own bump was not refused after %d bump calls: the test needs another bucket's bump to take the version", bumper.calls)
	}
	if !slices.ContainsFunc(bumper.committed, func(note cluster.BumpNote) bool { return note.BucketID == rig.bucketID && note.Drop }) {
		t.Fatalf("the drop of bucket %016x finished after %d bump calls and no committed bump carries its note (committed %+v, refused %+v): no other node sweeps the bucket",
			rig.bucketID, bumper.calls, bumper.committed, bumper.refused)
	}
	if _, found := rig.declaration(); found {
		t.Fatal("the declaration survived the drop")
	}
}

// TestARepeatedBumpNoteSweepsNothingMoreAndLeavesNoRecord (BUG-1051): the extra bump can carry
// a note every node already worked off. The second delivery writes the records again, the
// sweep passes over the bucket, deletes no further key and removes the records.
func TestARepeatedBumpNoteSweepsNothingMoreAndLeavesNoRecord(t *testing.T) {
	r := newU40Rig(t)
	bug1051HoldSweep(t, r.node)
	ctx := context.Background()
	for _, id := range []string{"ada", "grace"} {
		if err := r.insertUser(id); err != nil {
			t.Fatal(err)
		}
	}
	bumper := &bug1051Bumper{node: r.node, calls: 1} // records notes, lets no other bump in
	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, bumper
	if _, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"City"}}); err != nil {
		t.Fatal(err)
	}
	if len(bumper.committed) != 1 || len(bumper.committed[0].Retired) != 1 {
		t.Fatalf("the alter committed notes %+v, want one that retires one id", bumper.committed)
	}
	note := bumper.committed[0]
	if err := r.node.retire.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	swept := u43CountBucket(t, r.node, r.dbID, note.BucketID)
	if left := u43CountField(t, r.node, r.dbID, note.BucketID, note.Retired[0]); left != 0 || u43RecordCount(t, r.node) != 0 {
		t.Fatalf("after the first sweep %d City keys and %d records remain", left, u43RecordCount(t, r.node))
	}

	at := r.node.topology.Published(r.dbID)
	if err := r.node.BumpSchema(ctx, r.dbID, at, at+1, note); err != nil {
		t.Fatalf("the bump that repeats the note: %v", err)
	}
	if got := bug1051RetireRecords(t, r.node, note.Retired[0]); got == 0 {
		t.Fatal("the repeated note wrote no record: the test would show nothing about a second sweep")
	}
	if err := r.node.retire.Drain(ctx); err != nil {
		t.Fatalf("the sweep of the repeated note: %v", err)
	}
	if got := u43CountBucket(t, r.node, r.dbID, note.BucketID); got != swept {
		t.Fatalf("the bucket holds %d keys after the repeated note, %d before it: the second sweep deleted something", got, swept)
	}
	if left := u43RecordCount(t, r.node); left != 0 {
		t.Fatalf("%d retired-field records remain after the repeated note was worked off", left)
	}
	for _, id := range []string{"ada", "grace"} {
		if doc, err := r.node.Get(ctx, u30iDB, "User", id); err != nil || u30iString(t, doc, "Name") != "Ada" {
			t.Fatalf("document %s after the repeated note: %v %v", id, doc, err)
		}
	}
}
