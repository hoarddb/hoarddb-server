package harness_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// bug0938Pin creates buckets of database until one has its reverse-index document (the "_buckets"
// document under the bucket id) on victim and its declaration (the document under the name) on
// another member, so the loss of victim takes the reverse document and leaves the declaration.
// The id is random, so it creates as many as it takes; the placement is checked, never assumed.
func bug0938Pin(t *testing.T, c *harness.Cluster, database, victim string) (name string, bucketID uint64) {
	t.Helper()
	probe := otherRunning(t, c, victim)
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	for attempt := range 200 {
		name = fmt.Sprintf("pin%03d", attempt)
		encodedName, err := store.EncodeComponent(name)
		if err != nil {
			t.Fatalf("encoding %q: %v", name, err)
		}
		nameOwner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedName)), dbID)
		if !known || nameOwner == victim {
			continue
		}
		bug0834Retry(t, "creating "+name, func(ctx context.Context) error {
			_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, name, wire.Field{Name: "name", Type: "string"})
			return err
		})
		bucket, err := c.Node(probe).ClientBucket(proofCtx(t), database, name)
		if err != nil {
			t.Fatalf("looking up bucket %q: %v", name, err)
		}
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], bucket.BucketID)
		encodedID, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatalf("encoding bucket id %d: %v", bucket.BucketID, err)
		}
		reverseOwner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID)), dbID)
		if known && reverseOwner == victim {
			return name, bucket.BucketID
		}
	}
	t.Fatalf("no bucket of 200 had its reverse document on %s and its declaration elsewhere", victim)
	return "", 0
}

// bug0938Documents reads every document of database's "_buckets" from every running member: the
// declarations by name (name to bucket id) and the reverse-index documents by id (id to name).
func bug0938Documents(t *testing.T, c *harness.Cluster, database string) (declared map[string]uint64, reverse map[uint64]string) {
	t.Helper()
	declared, reverse, err := bug0938TryDocuments(t, c, database)
	if err != nil {
		t.Fatal(err)
	}
	return declared, reverse
}

// bug0938TryDocuments is bug0938Documents that returns a listing refusal instead of failing: a
// slot whose handoff is still open refuses a list for a few seconds after an activation.
func bug0938TryDocuments(t *testing.T, c *harness.Cluster, database string) (declared map[string]uint64, reverse map[uint64]string, err error) {
	t.Helper()
	return bug0938TryDocumentsOn(t, c, database, c.Running())
}

// bug0938TryDocumentsOn is bug0938TryDocuments over the named members.
func bug0938TryDocumentsOn(t *testing.T, c *harness.Cluster, database string, members []string) (declared map[string]uint64, reverse map[uint64]string, err error) {
	t.Helper()
	declared, reverse = map[string]uint64{}, map[uint64]string{}
	for _, id := range members {
		listed, err := c.Node(id).List(proofCtx(t), database, "_buckets", nil, 0)
		if err != nil {
			return nil, nil, fmt.Errorf("listing _buckets of %q on %s: %w", database, id, err)
		}
		for _, entry := range listed {
			doc := bson.Raw(entry.Body)
			key, err := doc.LookupErr("_id_")
			if err != nil {
				return nil, nil, fmt.Errorf("a _buckets document has no _id_: %w", err)
			}
			if key.Type == bsontype.String {
				binary := doc.Lookup("bucket_id")
				if _, raw, ok := binary.BinaryOK(); ok && len(raw) == 8 {
					declared[key.StringValue()] = bigEndian(raw)
				}
				continue
			}
			if _, raw, ok := key.BinaryOK(); ok && len(raw) == 8 {
				reverse[bigEndian(raw)] = doc.Lookup("name").StringValue()
			}
		}
	}
	return declared, reverse, nil
}

func bigEndian(raw []byte) uint64 { return binary.BigEndian.Uint64(raw) }

// TestReplaceAtRF1RebuildsALostReverseDocument is BUG-0938: replace-node --accept-loss at
// replication factor 1 wipes the replaced member, which here owns the reverse-index document of a
// bucket whose declaration lives on another member. A stand-in acknowledges writes to the bucket
// during the window; after the activation the new owner cannot resolve the bucket id, so every
// catch-up of its pairs was refused and the slots stayed held. The name document and the
// declaration are the source of truth (owner, 2026-11-24): the surviving member must rebuild the
// reverse document, the pairs must be released, and every acknowledged write must read back.
// The victim is pinned to own the reverse document (bug0938Pin), so the test fails every run
// before the fix, not one run in three.
func TestReplaceAtRF1RebuildsALostReverseDocument(t *testing.T) { bug0938Run(t) }

func bug0938Run(t *testing.T) { bug0938RunPlan(t, false) }

// TestReplaceAtRF1ReleasesAPairThatHoldsItsOwnReverseDocumentBehindARecord is a regression run of the
// self-block of BUG-0938, not a reproduction: it passed on the code before the fix in every ordering tried
// (a copy that already holds the pair resolves the entry through the stand-in before the activation), so
// the fix is pinned by TestACopyThatOwnsTheReverseSlotReadsTheEntryFromAnotherMember. The block it
// stands for: a window write of the bucket lands in the very slot that owns the bucket's reverse
// document and is ordered before the repair's insert of that document. The new owner applies the
// slot's catch-up in order, stops at the write for want of the entry, and the entry sits behind it
// in the same catch-up, so the pair could never release. The repair pass is held until after the
// write, and the write waits for the slot to be seeded, so both records are caught up, not seeded.
func TestReplaceAtRF1ReleasesAPairThatHoldsItsOwnReverseDocumentBehindARecord(t *testing.T) {
	bug0938RunPlan(t, true)
}

func bug0938RunPlan(t *testing.T, sameSlot bool) {
	gate := make(chan struct{})
	opts := harness.Options{FastDetection: true, WCTimeout: 5 * time.Second}
	if sameSlot {
		opts.BeforeReverseRepair = func(ctx context.Context) {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}
	c := harness.NewCluster(t, 3, opts)
	const database = "solo"
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, database, 1)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	leader := c.AwaitLeader(10 * time.Second)
	victim := otherRunning(t, c, leader)
	bucket, bucketID := bug0938Pin(t, c, database, victim)
	c.AwaitLeases(30 * time.Second)

	seed := func(id string) {
		bug0834Retry(t, "inserting "+id, func(ctx context.Context) error {
			owner, _, err := c.Node(c.Running()[0]).Owner(ctx, database, bucket, id)
			if err != nil {
				return err
			}
			_, err = c.Node(owner).Insert(ctx, database, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "Ada " + id}})
			return err
		})
	}
	for i := range 40 {
		seed(fmt.Sprintf("doc-%d", i))
	}

	var reverseBefore map[uint64]string
	c.Await("the reverse and declaration documents to list", 60*time.Second, func() bool {
		var err error
		_, reverseBefore, err = bug0938TryDocuments(t, c, database)
		return err == nil
	})
	if got := reverseBefore[bucketID]; got != bucket {
		t.Fatalf("before the loss the reverse document of %q holds %q, want %q", bucket, got, bucket)
	}
	dbID := c.Node(victim).State().Databases[0].ID
	c.Await(victim+" to report its pairs", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == victim && row.DBID == dbID {
				return true
			}
		}
		return false
	})
	// What survives the loss: the declarations the victim does not hold.
	var survivors map[string]uint64
	var withoutVictim []string
	for _, id := range c.Running() {
		if id != victim {
			withoutVictim = append(withoutVictim, id)
		}
	}
	c.Await("the surviving declarations to list", 60*time.Second, func() bool {
		var err error
		survivors, _, err = bug0938TryDocumentsOn(t, c, database, withoutVictim)
		return err == nil
	})
	if _, ok := survivors[bucket]; !ok {
		t.Fatalf("the declaration of %q is not on a surviving member: the pin is wrong", bucket)
	}

	wipeAndAwaitDown(t, c, victim)
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
		t.Fatalf("replace-node %s --accept-loss: %v", victim, err)
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("%s is %v right after the replace, want joining: the test has no window to write in", victim, row.State)
	}

	other := otherRunning(t, c, victim)
	c.AwaitLeases(30 * time.Second)
	windowEnd := time.Now().Add(40 * time.Second)
	var acked []string
	var lastWriteErr error
	writeWindow := func(id string) {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			owner, _, err := c.Node(other).Owner(ctx, database, bucket, id)
			if err == nil && owner == "" {
				err = fmt.Errorf("no member owns the slot of %q yet", id)
			}
			if err == nil {
				_, err = c.Node(owner).Insert(ctx, database, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "w " + id}})
			}
			cancel()
			if err == nil {
				acked = append(acked, id)
				return
			}
			lastWriteErr = err
			if time.Now().After(windowEnd) {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	for i := range 60 {
		writeWindow(fmt.Sprintf("win-%03d", i))
	}
	if sameSlot {
		// The record of the bucket in the slot that owns its reverse document, ordered before the
		// repair writes that document, and both after the joiner has everything it will hold: the
		// activation follows at once, so the slot is applied from the log's tail by the new owner, who
		// owns the slot by then, and not by a copy that could still read the entry at the stand-in.
		c.Await(victim+" to have pulled every pair", 120*time.Second, func() bool { return c.Node(victim).SeedingPairs() == 0 })
		reverseSlot := bug0938ReverseSlot(database, bucketID)
		c.Await("the slot of the reverse document to be seeded at "+victim, 120*time.Second, func() bool {
			return c.Node(victim).SlotRecordState(reverseSlot, uint64(dbID)) == machine.SlotReady
		})
		writeWindow(bug0938SameSlotID(t, database, bucket, bucketID))
		close(gate)
		c.Await("the repair to write the reverse document at the stand-in", 60*time.Second, func() bool {
			var standIns []string
			for _, id := range c.Running() {
				if id != victim {
					standIns = append(standIns, id)
				}
			}
			_, reverse, err := bug0938TryDocumentsOn(t, c, database, standIns)
			return err == nil && reverse[bucketID] == bucket
		})
	}
	if len(acked) == 0 {
		t.Fatalf("no write was acknowledged while the replaced member was joining (last error: %v); the test proves nothing", lastWriteErr)
	}

	c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)

	readDeadline := time.Now().Add(60 * time.Second)
	unreadable, onVictimSlots := 0, 0
	var first string
	for _, id := range acked {
		owner, _, _ := c.Node(other).Owner(proofCtx(t), database, bucket, id)
		if owner == victim {
			onVictimSlots++
		}
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := c.Node(other).Get(ctx, database, bucket, id)
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(readDeadline) {
				if first == "" {
					first = fmt.Sprintf("%s (owner %s): %v", id, owner, err)
				}
				unreadable++
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	t.Logf("%d window writes acknowledged, %d of them on %s's slots after the activation", len(acked), onVictimSlots, victim)
	if onVictimSlots == 0 {
		t.Fatalf("none of the %d window writes moved back to %s; the test proves nothing", len(acked), victim)
	}
	if unreadable > 0 {
		t.Errorf("%d of %d acknowledged window writes are unreadable after %s's activation (first %s)", unreadable, len(acked), victim, first)
	}

	// The rebuilt reverse document holds what the lost one held, and no surviving declaration
	// is without one.
	c.Await("every surviving declaration to have its reverse document", 30*time.Second, func() bool {
		declared, reverse, err := bug0938TryDocuments(t, c, database)
		if err != nil {
			return false
		}
		for name, id := range survivors {
			if declared[name] != id || reverse[id] != name {
				return false
			}
		}
		return true
	})
	declaredAfter, reverseAfter := bug0938Documents(t, c, database)
	if len(reverseAfter) != len(declaredAfter) {
		t.Errorf("%d reverse documents for %d declarations after the repair: an orphan or a missing entry", len(reverseAfter), len(declaredAfter))
	}
	if got := reverseAfter[bucketID]; got != bucket {
		t.Errorf("the rebuilt reverse document of %q holds %q, want %q", bucket, got, bucket)
	}
	for name, id := range survivors {
		if declaredAfter[name] != id {
			t.Errorf("the declaration of %q (id %d) is %d after the replace", name, id, declaredAfter[name])
		}
	}
}

// TestAMissingReverseDocumentRefusesTheCatchUpWithTheFix is BUG-0938's wire-level case: a node with
// a cold cache, given a record of a bucket id that has no reverse document, refuses it with a text
// that names the id, the cause and the repair, not "no such bucket".
func TestAMissingReverseDocumentRefusesTheCatchUpWithTheFix(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, "solo", 1)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	const missingID uint64 = 0x7e57ed0000000001
	missingText := id16Text(missingID)
	node := c.Node(c.Running()[0])
	err := node.SchemaReady(uint64(node.State().Databases[0].ID), cluster.Op{BucketID: missingID, DeclVersion: 1})
	requireRefusal(t, err, cluster.CodeUnavailable, "bucket id "+missingText, `database "solo"`, "solo._buckets", "show buckets in solo", "dump the database")
}

func id16Text(id uint64) string { return fmt.Sprintf("%016x", id) }

// bug0938ReverseSlot is the slot of the reverse document of bucketID.
func bug0938ReverseSlot(database string, bucketID uint64) uint16 {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], bucketID)
	encodedID, err := store.EncodeComponent(raw[:])
	if err != nil {
		panic(err) // a fixed 8-byte id always encodes
	}
	return storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID))
}

// bug0938SameSlotID finds a document id of bucket whose slot is the slot of the bucket's reverse
// document: a search over ids that hashes, about one id in 8192.
func bug0938SameSlotID(t *testing.T, database, bucket string, bucketID uint64) string {
	t.Helper()
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], bucketID)
	encodedID, err := store.EncodeComponent(raw[:])
	if err != nil {
		t.Fatalf("encoding bucket id %d: %v", bucketID, err)
	}
	reverseSlot := storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID))
	for i := range 2_000_000 {
		id := fmt.Sprintf("same-%d", i)
		encoded, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatalf("encoding %q: %v", id, err)
		}
		if storage.SlotOf(storage.PlacementKey(database, bucket, encoded)) == reverseSlot {
			return id
		}
	}
	t.Fatalf("no document id of %q falls in slot %d", bucket, reverseSlot)
	return ""
}
