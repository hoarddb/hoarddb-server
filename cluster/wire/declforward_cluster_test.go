package wire_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// The tests of the declaration-rewrite forward (BUG-1129, BUG-1133): a drop or an alter writes
// "_buckets" documents whose fields the key's owner builds under its pair lock, and a member that
// does not own the key now sends the step to the owner instead of refusing it.

const declForwardDB = "solo"

// declPlacement is one bucket and the members that own its two "_buckets" documents.
type declPlacement struct {
	name         string
	bucketID     uint64
	declOwner    string
	reverseOwner string
}

// neither is the member of c that owns neither document of p; the test fails when there is none.
func (p declPlacement) neither(t *testing.T, c *harness.Cluster) string {
	t.Helper()
	for _, id := range c.IDs() {
		if id != p.declOwner && id != p.reverseOwner {
			return id
		}
	}
	t.Fatalf("every member owns a document of bucket %q (declaration on %s, reverse document on %s)", p.name, p.declOwner, p.reverseOwner)
	return ""
}

// declForwardCluster is three members and one RF 1 database, leases held.
func declForwardCluster(t *testing.T) *harness.Cluster {
	t.Helper()
	return declForwardClusterWith(t, harness.Options{FastDetection: true})
}

// declForwardClusterWith is declForwardCluster with the harness options a test needs.
func declForwardClusterWith(t *testing.T, opts harness.Options) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, 3, opts)
	declForwardRetry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, declForwardDB, 1)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)
	return c
}

// declForwardRetry runs attempt until it succeeds: a cluster that has only just formed refuses a
// statement for a lease or a leader it does not hold yet.
func declForwardRetry(t *testing.T, what string, attempt func(context.Context) error) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := attempt(ctx)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// declForwardFind creates buckets named prefix000, prefix001, ... until count of them satisfy
// wanted, and returns those. The bucket id is random, so the placement is found, never assumed.
func declForwardFind(t *testing.T, c *harness.Cluster, prefix string, count int, wanted func(declPlacement) bool) []declPlacement {
	t.Helper()
	probe := c.Running()[0]
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	var found []declPlacement
	for attempt := 0; attempt < 200 && len(found) < count; attempt++ {
		name := fmt.Sprintf("%s%03d", prefix, attempt)
		declForwardRetry(t, "creating "+name, func(ctx context.Context) error {
			_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, declForwardDB, name, wire.Field{Name: "name", Type: "string"})
			return err
		})
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		bucket, err := c.Node(probe).ClientBucket(ctx, declForwardDB, name)
		cancel()
		if err != nil {
			t.Fatalf("looking up bucket %q: %v", name, err)
		}
		encodedName, err := store.EncodeComponent(name)
		if err != nil {
			t.Fatalf("encoding %q: %v", name, err)
		}
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], bucket.BucketID)
		encodedID, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatalf("encoding bucket id %016x: %v", bucket.BucketID, err)
		}
		declOwner, declKnown := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(declForwardDB, "_buckets", encodedName)), dbID)
		reverseOwner, reverseKnown := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(declForwardDB, "_buckets", encodedID)), dbID)
		if !declKnown || !reverseKnown {
			continue
		}
		placement := declPlacement{name: name, bucketID: bucket.BucketID, declOwner: declOwner, reverseOwner: reverseOwner}
		if wanted(placement) {
			found = append(found, placement)
		}
	}
	if len(found) < count {
		t.Fatalf("only %d of 200 buckets had the placement the test needs, want %d", len(found), count)
	}
	return found
}

func declForwardSplit(p declPlacement) bool { return p.declOwner != p.reverseOwner }

// declForwardDocuments lists the "_buckets" documents every member of c holds: the declarations by
// name and the reverse-index documents by bucket id.
func declForwardDocuments(c *harness.Cluster) (declared map[string]uint64, reverse map[uint64]string, err error) {
	return declForwardDocumentsOn(c, c.Running())
}

// declForwardDocumentsOn is declForwardDocuments over the named members only.
func declForwardDocumentsOn(c *harness.Cluster, members []string) (declared map[string]uint64, reverse map[uint64]string, err error) {
	declared, reverse = map[string]uint64{}, map[uint64]string{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, id := range members {
		listed, err := c.Node(id).List(ctx, declForwardDB, "_buckets", nil, 0)
		if err != nil {
			return nil, nil, fmt.Errorf("listing _buckets on %s: %w", id, err)
		}
		for _, entry := range listed {
			doc := bson.Raw(entry.Body)
			key, err := doc.LookupErr("_id_")
			if err != nil {
				return nil, nil, fmt.Errorf("a _buckets document has no _id_: %w", err)
			}
			if key.Type == bsontype.String {
				if _, raw, ok := doc.Lookup("bucket_id").BinaryOK(); ok && len(raw) == 8 {
					declared[key.StringValue()] = binary.BigEndian.Uint64(raw)
				}
				continue
			}
			if _, raw, ok := key.BinaryOK(); ok && len(raw) == 8 {
				reverse[binary.BigEndian.Uint64(raw)] = doc.Lookup("name").StringValue()
			}
		}
	}
	return declared, reverse, nil
}

// declForwardAwaitFreed waits until neither document of p is on any member, and then until no
// member holds a 'b' record: the name and the id are free and no member is still retrying.
func declForwardAwaitFreed(t *testing.T, c *harness.Cluster, p declPlacement) {
	t.Helper()
	c.Await(fmt.Sprintf("the declaration of dropped bucket %q (owner %s) to be gone on every member", p.name, p.declOwner), 30*time.Second, func() bool {
		declared, _, err := declForwardDocuments(c)
		_, present := declared[p.name]
		return err == nil && !present
	})
	c.Await(fmt.Sprintf("the reverse-index document of dropped bucket %q, id %016x (owner %s), to be gone on every member: the id is never freed (BUG-1133)", p.name, p.bucketID, p.reverseOwner), 45*time.Second, func() bool {
		_, reverse, err := declForwardDocuments(c)
		_, present := reverse[p.bucketID]
		return err == nil && !present
	})
}

// declForwardAwaitNoRecords waits until no member of c holds a 'b' record.
func declForwardAwaitNoRecords(t *testing.T, c *harness.Cluster) {
	t.Helper()
	c.Await("every member to hold no 'b' record of a dropped bucket", 45*time.Second, func() bool {
		for _, id := range c.Running() {
			if pending, err := c.Node(id).PendingBucketRecords(); err != nil || pending != 0 {
				return false
			}
		}
		return true
	})
}

func declForwardNotFound(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound
}

// TestDropBucketThroughANonOwnerCompletes is BUG-1129 for a drop (spec T1): one DropBucket on the
// member that owns neither the declaration nor the reverse-index document finishes the drop.
func TestDropBucketThroughANonOwnerCompletes(t *testing.T) {
	c := declForwardCluster(t)
	bucket := declForwardFind(t, c, "drop", 1, declForwardSplit)[0]
	c.AwaitLeases(30 * time.Second)
	through := bucket.neither(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Node(through).DropBucket(ctx, declForwardDB, bucket.name); err != nil {
		t.Fatalf("dropping bucket %q through %s, which owns neither its declaration (%s) nor its reverse-index document (%s): %v", bucket.name, through, bucket.declOwner, bucket.reverseOwner, err)
	}
	declForwardAwaitFreed(t, c, bucket)
	declForwardRetry(t, "creating "+bucket.name+" again", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, declForwardDB, bucket.name, wire.Field{Name: "name", Type: "string"})
		return err
	})
	again, err := c.Node(through).ClientBucket(ctx, declForwardDB, bucket.name)
	if err != nil {
		t.Fatalf("looking up the re-created bucket %q: %v", bucket.name, err)
	}
	if again.BucketID == bucket.bucketID {
		t.Fatalf("the re-created bucket %q carries the freed id %016x, want a new one", bucket.name, bucket.bucketID)
	}
}

// TestAlterBucketThroughANonOwnerCompletes is BUG-1129 for an alter (spec T2): one AlterBucket on
// a member that does not own the declaration returns the new table, and every member serves it.
func TestAlterBucketThroughANonOwnerCompletes(t *testing.T) {
	c := declForwardCluster(t)
	bucket := declForwardFind(t, c, "alter", 1, declForwardSplit)[0]
	c.AwaitLeases(30 * time.Second)
	through := bucket.neither(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	table, err := c.Node(through).AlterBucket(ctx, declForwardDB, bucket.name, wire.AlterChange{Add: []wire.FieldEntry{{Name: "age", Type: "int"}}})
	if err != nil {
		t.Fatalf("altering bucket %q through %s, which does not own its declaration (%s): %v", bucket.name, through, bucket.declOwner, err)
	}
	hasAge := func(entries []wire.FieldEntry) bool {
		for _, entry := range entries {
			if entry.Name == "age" {
				return true
			}
		}
		return false
	}
	if !hasAge(table.Entries) {
		t.Fatalf("the table the alter returned has no field age: %+v", table.Entries)
	}
	for _, id := range c.IDs() {
		c.Await("member "+id+" to serve field age of "+bucket.name, 30*time.Second, func() bool {
			served, err := c.Node(id).ClientBucket(ctx, declForwardDB, bucket.name)
			_, declared := served.FieldIDs["age"]
			return err == nil && declared
		})
	}
}

// TestAStartedDropFreesTheBucketIDWhateverTheOwners is BUG-1133 (spec T3): the frees the sweep
// loop makes after a started drop complete although the declaration and the reverse-index document
// have different owners, and no member is left with a record it retries for ever.
func TestAStartedDropFreesTheBucketIDWhateverTheOwners(t *testing.T) {
	t.Run("after_the_refusal_was_followed", func(t *testing.T) {
		c := declForwardCluster(t)
		bucket := declForwardFind(t, c, "leak", 1, declForwardSplit)[0]
		c.AwaitLeases(30 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		// Before the fix the first call is refused at the reverse-index marker and names the second
		// member; following it is the sequence that leaks the id. Either answer is accepted here: the
		// test is about what the loops do afterwards.
		_, first := c.Node(bucket.declOwner).StartDropBucket(ctx, declForwardDB, bucket.name)
		_, second := c.Node(bucket.reverseOwner).StartDropBucket(ctx, declForwardDB, bucket.name)
		if second != nil && !declForwardNotFound(second) {
			t.Fatalf("starting the drop of %q on %s, the owner of its reverse-index document (after %s answered %v): %v", bucket.name, bucket.reverseOwner, bucket.declOwner, first, second)
		}
		declForwardAwaitFreed(t, c, bucket)
		declForwardAwaitNoRecords(t, c)
	})
	t.Run("through_each_member", func(t *testing.T) {
		c := declForwardCluster(t)
		buckets := declForwardFind(t, c, "each", 3, declForwardSplit)
		c.AwaitLeases(30 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		for i, id := range c.IDs() {
			if _, err := c.Node(id).StartDropBucket(ctx, declForwardDB, buckets[i].name); err != nil {
				t.Fatalf("starting the drop of %q (declaration on %s, reverse document on %s) on %s: %v", buckets[i].name, buckets[i].declOwner, buckets[i].reverseOwner, id, err)
			}
		}
		for _, bucket := range buckets {
			declForwardAwaitFreed(t, c, bucket)
		}
		declForwardAwaitNoRecords(t, c)
	})
}

// TestADropInterruptedAfterAForwardedStepFinishesOnAnyMember is the repeat guarantee across the
// forward (spec T4, G3): a drop that dies after its marker, its reverse-index marker or its
// declaration delete, each sent through a member that owns neither key, is finished by a repeat on
// another member.
func TestADropInterruptedAfterAForwardedStepFinishesOnAnyMember(t *testing.T) {
	c := declForwardCluster(t)
	steps := []string{"marker", "reverse", "declaration"}
	buckets := declForwardFind(t, c, "cut", len(steps), declForwardSplit)
	c.AwaitLeases(30 * time.Second)
	errCrash := errors.New("the test ended the drop here")
	for i, step := range steps {
		bucket := buckets[i]
		first := bucket.neither(t, c)
		// The repeat goes through a different member each time: the declaration's owner, the reverse
		// document's owner, then the declaration's owner of the third bucket.
		repeat := []string{bucket.declOwner, bucket.reverseOwner, bucket.declOwner}[i]
		c.Node(first).SetDropCrashAfter(func(reached string) error {
			if reached == step {
				return errCrash
			}
			return nil
		})
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		err := c.Node(first).DropBucket(ctx, declForwardDB, bucket.name)
		c.Node(first).SetDropCrashAfter(nil)
		// The marker and the reverse-index marker come before the bump, so the run always reaches
		// them. After the bump every member's loop sweeps too, and the first to finish frees the
		// name: a run the loops beat to the declaration delete finds it gone and ends well, without
		// reaching the step. Both are a drop that the repeat below must leave finished.
		if !errors.Is(err, errCrash) && (err != nil || step != "declaration") {
			cancel()
			t.Fatalf("the drop of %q through %s was to end after step %q; it answered %v", bucket.name, first, step, err)
		}
		if err := c.Node(repeat).DropBucket(ctx, declForwardDB, bucket.name); err != nil && !declForwardNotFound(err) {
			cancel()
			t.Fatalf("the repeat on %s of the drop of %q that ended after step %q on %s: %v", repeat, bucket.name, step, first, err)
		}
		cancel()
		declForwardAwaitFreed(t, c, bucket)
	}
	declForwardAwaitNoRecords(t, c)
}

// TestTwoMembersFreeingTheSameBucketBothFinish pins I5 (spec T13): two members that own neither
// document of a dropping bucket run the frees at the same time; both finish, both documents are
// gone and no member keeps a record. The members' own loops run the same hook meanwhile, so the
// test holds whichever of them reaches the owner first.
func TestTwoMembersFreeingTheSameBucketBothFinish(t *testing.T) {
	c := declForwardCluster(t)
	bucket := declForwardFind(t, c, "both", 1, func(p declPlacement) bool { return p.declOwner == p.reverseOwner })[0]
	c.AwaitLeases(30 * time.Second)
	dbID := uint64(c.Node(bucket.declOwner).State().Databases[0].ID)
	var others []string
	for _, id := range c.IDs() {
		if id != bucket.declOwner {
			others = append(others, id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Started on the member that owns both documents, so the start itself never needed a forward.
	if _, err := c.Node(bucket.declOwner).StartDropBucket(ctx, declForwardDB, bucket.name); err != nil {
		t.Fatalf("starting the drop of %q on %s, which owns both its documents: %v", bucket.name, bucket.declOwner, err)
	}
	failures := make([]error, len(others))
	var wg sync.WaitGroup
	for i, id := range others {
		wg.Add(1)
		go func() {
			defer wg.Done()
			failures[i] = c.Node(id).FinishSwept(ctx, dbID, bucket.bucketID)
		}()
	}
	wg.Wait()
	for i, err := range failures {
		if err != nil {
			t.Errorf("freeing bucket %q from %s, which owns neither document (owner %s): %v", bucket.name, others[i], bucket.declOwner, err)
		}
	}
	declForwardAwaitFreed(t, c, bucket)
	declForwardAwaitNoRecords(t, c)
}

// declForwardWindowHolds reports whether the silent-owner premise holds for p, whose declaration
// owner is already stalled: the declaration still stands on its owner and the reverse-index
// document still stands on its own. Both reads are local, so they work while the owner is silent.
// Run after the stall, the first read shows the declaration delete had not been applied by then;
// the loops delete the declaration before the reverse document, and a reverse delete reads the
// declaration at the silent owner, which fails, so the reverse document cannot go from here
// (BUG-1173). A candidate for which this is false is given up, not trusted.
func declForwardWindowHolds(c *harness.Cluster, p declPlacement) bool {
	declared, _, err := declForwardDocumentsOn(c, []string{p.declOwner})
	if err != nil || declared[p.name] != p.bucketID {
		return false
	}
	_, reverse, err := declForwardDocumentsOn(c, []string{p.reverseOwner})
	return err == nil && reverse[p.bucketID] == p.name
}

// TestTheSilentOwnerWindowRefusesADeclarationTheLoopsAlreadyDeleted is the deterministic form of
// BUG-1173: a drop that died after its declaration delete leaves the reverse-index document
// standing and the declaration gone, which is the state a sweep loop that beat the test to the
// declaration delete leaves. With the owner stalled the reverse document stands (the old check),
// yet the premise of the silent-owner test does not hold, and the window check must say so.
func TestTheSilentOwnerWindowRefusesADeclarationTheLoopsAlreadyDeleted(t *testing.T) {
	c := declForwardClusterWith(t, harness.Options{NoDetection: true})
	leader := c.AwaitLeader(30 * time.Second)
	bucket := declForwardFind(t, c, "gone", 1, func(p declPlacement) bool { return p.declOwner != p.reverseOwner && p.declOwner != leader })[0]
	c.AwaitLeases(30 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := c.Node(bucket.declOwner).StartDropBucket(ctx, declForwardDB, bucket.name); err != nil {
		t.Fatalf("starting the drop of %q: %v", bucket.name, err)
	}
	// The hook as the loop runs it, ended after the declaration delete by the seam. The seam sits on
	// the dropper FinishSwept uses, not on the loop's own, so the loops are not stopped by it.
	member := bucket.reverseOwner
	errCrash := errors.New("the test ended the hook here")
	c.Node(member).SetDropCrashAfter(func(reached string) error {
		if reached == "declaration" {
			return errCrash
		}
		return nil
	})
	dbID := uint64(c.Node(leader).State().Databases[0].ID)
	err := c.Node(member).FinishSwept(ctx, dbID, bucket.bucketID)
	c.Node(member).SetDropCrashAfter(nil)
	if !errors.Is(err, errCrash) {
		t.Skipf("a sweep loop freed %q before the hook reached its declaration step (%v): no state to test", bucket.name, err)
	}
	c.Stall(bucket.declOwner, true)
	defer c.Stall(bucket.declOwner, false)
	if declared, _, err := declForwardDocumentsOn(c, []string{bucket.declOwner}); err != nil || declared[bucket.name] != 0 {
		t.Fatalf("the declaration of %q still stands on %s (%v, err %v) after the run deleted it", bucket.name, bucket.declOwner, declared[bucket.name], err)
	}
	if declForwardWindowHolds(c, bucket) {
		t.Fatalf("the window check accepted %q, whose declaration is already gone from the stalled %s: a hook for it would not be blocked by the silent owner", bucket.name, bucket.declOwner)
	}
}

// TestASilentOwnerCostsTheSweepLoopOneBoundedForward is G4 and M6 (spec T9): the frees the sweep
// loop sends to another member are bounded like other peer calls. Member A holds two dropped
// buckets: one whose declaration is on O, one whose documents are both A's own. O stops answering
// with its sockets open and is not marked down. A's hook for the first fails within the bound and
// keeps its record, the hook for the second still frees it, and once O answers again the
// first is freed too. Without the bound the hook never returns, and A's serial pass reclaims
// nothing else until the connection breaks. Before the forward existed the hook was refused at
// once and the first bucket was never freed (BUG-1133), which is where this test fails there.
func TestASilentOwnerCostsTheSweepLoopOneBoundedForward(t *testing.T) {
	// No member is marked down during the test: a silent owner that is committed down is refused
	// locally, at once, which is another branch than the one this test is about.
	c := declForwardClusterWith(t, harness.Options{NoDetection: true})
	leader := c.AwaitLeader(30 * time.Second)
	// Stalling the Raft leader would add an election to the test, so the silent owner is not it.
	remote := declForwardFind(t, c, "far", 8, func(p declPlacement) bool { return p.declOwner != p.reverseOwner && p.declOwner != leader })
	// Every bucket the test needs exists before a member falls silent: a create reads declarations
	// from their owners. The second bucket has both documents on the member whose hook is watched,
	// which is the owner of the first one's reverse-index document.
	nearOf := map[string]declPlacement{}
	for _, candidate := range remote {
		member := candidate.reverseOwner
		if _, found := nearOf[member]; !found {
			nearOf[member] = declForwardFind(t, c, "near"+member, 1, func(p declPlacement) bool { return p.declOwner == member && p.reverseOwner == member })[0]
		}
	}
	c.AwaitLeases(30 * time.Second)
	dbID := uint64(c.Node(leader).State().Databases[0].ID)

	// The loops free a dropped bucket about a second after its bump, so the owner is stalled right
	// after the start; a candidate the loops beat to it is given up and the next one is tried.
	var far declPlacement
	var silent, member string
	for _, candidate := range remote {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		_, err := c.Node(candidate.declOwner).StartDropBucket(ctx, declForwardDB, candidate.name)
		if err != nil {
			// Before the fix the start is refused at the reverse-index marker and finishes on the
			// reverse document's owner.
			_, err = c.Node(candidate.reverseOwner).StartDropBucket(ctx, declForwardDB, candidate.name)
		}
		c.Stall(candidate.declOwner, true)
		cancel()
		if err != nil {
			c.Stall(candidate.declOwner, false)
			t.Fatalf("starting the drop of %q (declaration on %s, reverse document on %s): %v", candidate.name, candidate.declOwner, candidate.reverseOwner, err)
		}
		if declForwardWindowHolds(c, candidate) {
			far, silent, member = candidate, candidate.declOwner, candidate.reverseOwner
			break
		}
		c.Stall(candidate.declOwner, false)
	}
	if silent == "" {
		t.Fatalf("the loops freed each of %d dropped buckets before its declaration's owner could be stalled: the test has no window", len(remote))
	}
	defer c.Stall(silent, false)

	// The hook, as the loop runs it: no deadline of its own.
	// Without the bound a call on a connection the owner holds open never returns, and one that
	// has to dial first fails at the dial's own five seconds; the margin stays under that.
	const bound, margin = 2 * time.Second, 2 * time.Second
	hook := make(chan error, 1)
	begun := time.Now()
	go func() { hook <- c.Node(member).FinishSwept(context.Background(), dbID, far.bucketID) }()
	select {
	case err := <-hook:
		if err == nil {
			t.Fatalf("freeing %q from %s succeeded while %s, the owner of its declaration, answers nothing", far.name, member, silent)
		}
		if elapsed := time.Since(begun); elapsed > bound+margin {
			t.Fatalf("the hook on %s failed after %s (%v); want it within the %s peer-call bound and a margin", member, elapsed, err, bound)
		}
	case <-time.After(20 * time.Second):
		c.Stall(silent, false)
		t.Fatalf("the hook on %s had not returned 20 s after it sent the declaration delete of %q to the silent %s: a forward from the sweep loop has no bound, so the loop's pass is parked", member, far.name, silent)
	}

	// The next hook of the member's pass: a second bucket, both documents on the member itself,
	// dropped while the owner is silent. It is run as the pass runs it, after the failed one, and
	// must free the bucket. The pass itself is not waited for: before each record it reads the
	// record's declaration, and for the first bucket that read goes to the silent owner and costs
	// the declaration lane's own bound, once per slot the member holds.
	near := nearOf[member]
	declForwardRetry(t, "starting the drop of "+near.name+" on "+member, func(ctx context.Context) error {
		_, err := c.Node(member).StartDropBucket(ctx, declForwardDB, near.name)
		if declForwardNotFound(err) {
			return nil
		}
		return err
	})
	if err := c.Node(member).FinishSwept(context.Background(), dbID, near.bucketID); err != nil {
		t.Fatalf("the hook on %s for %q, whose documents are both its own, failed while %s is silent: %v", member, near.name, silent, err)
	}
	if declared, reverse, err := declForwardDocumentsOn(c, []string{member}); err != nil || declared[near.name] != 0 || reverse[near.bucketID] != "" {
		t.Fatalf("after its hook ran on %s, %q is still declared (%016x) or numbered (%q), err %v", member, near.name, declared[near.name], reverse[near.bucketID], err)
	}
	if pending, err := c.Node(member).PendingBucketRecords(); err != nil || pending == 0 {
		t.Fatalf("%s holds %d 'b' records (err %v) while the owner of %q is silent; want the record of the bucket it could not free kept", member, pending, err, far.name)
	}
	if _, reverse, err := declForwardDocumentsOn(c, []string{member}); err != nil || reverse[far.bucketID] != far.name {
		t.Fatalf("the reverse-index document of %q is gone from %s (err %v) although %s, which owns the declaration its delete is checked against, answered nobody", far.name, member, err, silent)
	}

	c.Stall(silent, false)
	// Each member sweeps two buckets here, one record per slot it holds, and the hook runs after a
	// bucket's last record: about a minute under the race detector, so this wait is longer than the
	// other tests'.
	c.Await(fmt.Sprintf("bucket %q to be freed and every 'b' record worked once %s answers again (BUG-1133 before the forward existed)", far.name, silent), 4*time.Minute, func() bool {
		declared, reverse, err := declForwardDocuments(c)
		if err != nil || declared[far.name] != 0 || reverse[far.bucketID] != "" {
			return false
		}
		for _, id := range c.Running() {
			if pending, err := c.Node(id).PendingBucketRecords(); err != nil || pending != 0 {
				return false
			}
		}
		return true
	})
}

// TestAForwardedRewriteAtHopOneIsNotForwardedAgain is the hop rule for the new kind (spec T5): a
// member that does not own the key and is sent a FORWARD_REWRITE refuses it NOT_OWNER, sends
// the step to nobody and writes nothing. The step is the dropping marker of an active bucket, so
// a member that passed it on would leave the bucket dropping; it is read back active.
func TestAForwardedRewriteAtHopOneIsNotForwardedAgain(t *testing.T) {
	c := declForwardCluster(t)
	bucket := declForwardFind(t, c, "hop", 1, declForwardSplit)[0]
	c.AwaitLeases(30 * time.Second)
	bystander := bucket.neither(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err := c.Node(bystander).ServeForwardRewriteForTest(ctx, declForwardDB, bucket.name, bucket.bucketID, wire.RewriteDropMarker)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotOwner || !strings.Contains(refusal.Message, "Nothing was written") {
		t.Fatalf("%s, which does not own the declaration of %q (%s does), answered a forwarded marker with %v; want NOT_OWNER, nothing written: a write that came from a member is never sent on", bystander, bucket.name, bucket.declOwner, err)
	}
	// An alter is refused BUCKET_DROPPING on a bucket whose marker was written.
	if _, err := c.Node(bucket.declOwner).AlterBucket(ctx, declForwardDB, bucket.name, wire.AlterChange{Add: []wire.FieldEntry{{Name: "age", Type: "int"}}}); err != nil {
		t.Fatalf("the bucket %q is not whole after the refused frame: an alter on its owner %s answered %v", bucket.name, bucket.declOwner, err)
	}
	if declared, reverse, err := declForwardDocuments(c); err != nil || declared[bucket.name] != bucket.bucketID || reverse[bucket.bucketID] != bucket.name {
		t.Fatalf("the refused frame changed the documents of %q: declared %v, reverse %v, err %v", bucket.name, declared[bucket.name], reverse[bucket.bucketID], err)
	}
}
