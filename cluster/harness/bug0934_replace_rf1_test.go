package harness_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// bug0934Victim picks the follower the test wipes and replaces: one that owns neither of the two
// "_buckets" documents that declare the test bucket (the one under its name and the reverse-index
// one under its id). When the replaced member owned either, the stand-in keeps acknowledging window
// writes on its cached declaration but every catch-up after the activation fails ("this copy does
// not hold the declaration of bucket ... no such bucket") and the pairs stay held: a separate
// defect, BUG-0938, that would make this test fail about one run in three for a reason that has
// nothing to do with the handoff target. The bucket id is random, so the layout is not fixed; with
// three members both followers can be excluded, and then ok is false and the caller builds a fresh
// cluster.
func bug0934Victim(t *testing.T, c *harness.Cluster, database string) (victim string, ok bool) {
	t.Helper()
	leader := c.AwaitLeader(10 * time.Second)
	probe := c.Running()[0]
	bucket, err := c.Node(probe).ClientBucket(proofCtx(t), database, replaceBucket)
	if err != nil {
		t.Fatalf("looking up bucket %q in %q: %v", replaceBucket, database, err)
	}
	var rawID [8]byte
	binary.BigEndian.PutUint64(rawID[:], bucket.BucketID)
	encodedID, err := store.EncodeComponent(rawID[:])
	if err != nil {
		t.Fatalf("encoding bucket id %d: %v", bucket.BucketID, err)
	}
	reverseSlot := storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID))
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	reverseOwner, known := c.Node(probe).OwnerOfSlot(reverseSlot, dbID)
	if !known {
		t.Fatalf("no owner is known for slot %d, the reverse-index document of bucket %q", reverseSlot, replaceBucket)
	}
	nameOwner, _, err := c.Node(probe).Owner(proofCtx(t), database, "_buckets", replaceBucket)
	if err != nil {
		t.Fatalf("finding the owner of the declaration document of bucket %q: %v", replaceBucket, err)
	}
	for _, id := range c.Running() {
		if id != leader && id != reverseOwner && id != nameOwner {
			return id, true
		}
	}
	t.Logf("every follower owns a declaration document of bucket %q (reverse %s, name %s, leader %s)", replaceBucket, reverseOwner, nameOwner, leader)
	return "", false
}

// bug0934WriteThroughOwner inserts id through its owner, asked at via, retrying until it is
// acknowledged or until gives up; it returns the owner and the last error.
func bug0934WriteThroughOwner(c *harness.Cluster, via, database, id string, until time.Time) (string, error) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		owner, _, err := c.Node(via).Owner(ctx, database, replaceBucket, id)
		if err == nil {
			_, err = c.Node(owner).Insert(ctx, database, replaceBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "w " + id}})
		}
		cancel()
		if err == nil || time.Now().After(until) {
			return owner, err
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// TestReplaceAtRF1KeepsWindowWritesReadable is BUG-0934: replace-node --accept-loss at replication
// factor 1 makes the replaced member joining, so another member stands in for its slots and
// acknowledges writes while it seeds. At the activation the slots move back; the stand-in, the only
// old copy, answers retired, and the handoff target was never computed: the window writes on those
// slots stayed unreadable and the slots refused new writes for as long as anyone retried. Every
// acknowledged window write must read back after the activation, and the member's slots must take
// writes. The loss the operator accepted is only what the wiped member held before the replace.
//
// The victim must not own a declaration document of the bucket (bug0934Victim, BUG-0938), so the
// test builds a fresh cluster, as a subtest each, until one has such a follower. A skipped layout is
// a BUG-0938 case.
func TestReplaceAtRF1KeepsWindowWritesReadable(t *testing.T) {
	const attempts = 8
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			// No JoinerActivation: the replaced member stays joining until the test activates it, so
			// the window is the test's to write in.
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
			replaceSeed(t, c, "solo", 1, 40)
			victim, ok := bug0934Victim(t, c, "solo")
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			bug0934ReplaceAndRead(t, c, "solo", victim)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the bucket's declaration documents", attempts)
}

func bug0934ReplaceAndRead(t *testing.T, c *harness.Cluster, database, victim string) {
	t.Helper()
	dbID := c.Node(victim).State().Databases[0].ID
	c.Await(victim+" to report its pairs", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == victim && row.DBID == dbID {
				return true
			}
		}
		return false
	})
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
	for i := range 60 {
		id := fmt.Sprintf("win-%03d", i)
		if _, err := bug0934WriteThroughOwner(c, other, database, id, windowEnd); err == nil {
			acked = append(acked, id)
		}
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("%s left joining during the window (%v): the window writes were not all made while it was joining", victim, row.State)
	}
	if len(acked) == 0 {
		t.Fatal("no write was acknowledged while the replaced member was joining; the test proves nothing")
	}

	c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)

	// A handoff that completes is done within a few retries; the defect never completes, so the
	// bound only decides how long a red run takes.
	readDeadline := time.Now().Add(60 * time.Second)
	unreadable, onVictim := 0, 0
	var firstUnreadable string
	for _, id := range acked {
		owner, _, _ := c.Node(other).Owner(proofCtx(t), database, replaceBucket, id)
		if owner == victim {
			onVictim++
		}
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := c.Node(other).Get(ctx, database, replaceBucket, id)
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(readDeadline) {
				if firstUnreadable == "" {
					firstUnreadable = fmt.Sprintf("%s (owner %s): %v", id, owner, err)
				}
				unreadable++
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	t.Logf("%d window writes acknowledged, %d of them on %s's slots after the activation", len(acked), onVictim, victim)
	if onVictim == 0 {
		t.Fatalf("none of the %d window writes moved back to %s; the test proves nothing", len(acked), victim)
	}
	if unreadable > 0 {
		t.Errorf("%d of %d acknowledged window writes are unreadable after %s's activation (first %s)", unreadable, len(acked), victim, firstUnreadable)
	}

	writeDeadline := time.Now().Add(60 * time.Second)
	refused, onVictimNew := 0, 0
	var firstRefusal error
	for i := range 40 {
		owner, err := bug0934WriteThroughOwner(c, other, database, fmt.Sprintf("post-%03d", i), writeDeadline)
		if owner != victim {
			continue
		}
		onVictimNew++
		if err != nil {
			refused++
			if firstRefusal == nil {
				firstRefusal = err
			}
		}
	}
	if onVictimNew == 0 {
		t.Fatalf("none of 40 new writes fell on %s's slots; the test proves nothing about them", victim)
	}
	if refused > 0 {
		t.Errorf("%d of %d new writes on %s's slots were refused after its activation (first: %v)", refused, onVictimNew, victim, firstRefusal)
	}
}
