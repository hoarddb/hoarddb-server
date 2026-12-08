package wire_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// countWorld is a three-node cluster with one database at the given replication factor and one
// bucket holding docs documents inserted through all three nodes in turn.
type countWorld struct {
	c        *harness.Cluster
	database string
	bucket   string
	ids      []string
}

func newCountWorld(t *testing.T, rf, docs int) *countWorld {
	t.Helper()
	const database, bucket = "app", "users"
	c := harness.NewCluster(t, 3, harness.Options{RaftTimeout: 400 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(ctx, database, rf); err != nil {
		t.Fatal(err)
	}
	c.AwaitConverged(10 * time.Second)
	for range 20 {
		c.AwaitLeases(30 * time.Second)
		_, err := leader.CreateBucket(ctx, database, bucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "city", Type: "string"})
		if err == nil {
			break
		}
		if !strings.Contains(err.Error(), "lease") {
			t.Fatal(err)
		}
	}
	world := &countWorld{c: c, database: database, bucket: bucket}
	for i := range docs {
		id := fmt.Sprintf("doc-%04d", i)
		city := "Oslo"
		if i%4 == 0 {
			city = "Bergen"
		}
		var last error
		for range 40 {
			_, last = c.Node(c.IDs()[i%3]).Insert(ctx, database, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "n"}, {Key: "city", Value: city}})
			if last == nil || strings.Contains(last.Error(), "already exists") {
				last = nil
				break
			}
			c.AwaitLeases(30 * time.Second)
			time.Sleep(100 * time.Millisecond)
		}
		if last != nil {
			t.Fatalf("insert of %s: %v", id, last)
		}
		world.ids = append(world.ids, id)
	}
	return world
}

// TestCountAnswersTheWholeBucketThroughEveryNode is BUG-0849: a bucket's documents are spread
// over the owners of its slots, and a count through any node must be the bucket's count, not the
// share of the node that was asked (a third on three nodes). Run at three copies too, where every
// node holds every slot and still owns only a third of them: the copies must not be added up.
func TestCountAnswersTheWholeBucketThroughEveryNode(t *testing.T) {
	const docs = 60
	for _, rf := range []int{2, 3} {
		t.Run(fmt.Sprintf("RF%d", rf), func(t *testing.T) {
			world := newCountWorld(t, rf, docs)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			owners := map[string]bool{}
			for _, id := range world.ids {
				owner, _, err := world.c.Node("n1").Owner(ctx, world.database, world.bucket, id)
				if err != nil {
					t.Fatal(err)
				}
				owners[owner] = true
			}
			if len(owners) != 3 {
				t.Fatalf("the documents have owners %v; the test needs all three nodes to own some", owners)
			}
			bergen := (docs + 3) / 4
			for _, id := range world.c.IDs() {
				node := world.c.Node(id)
				got, err := node.Count(ctx, wire.CountRequest{Database: world.database, Bucket: world.bucket})
				if err != nil || got != docs {
					t.Errorf("count through %s at RF %d = %d, %v; want %d", id, rf, got, err, docs)
				}
				filtered, err := node.Count(ctx, wire.CountRequest{Database: world.database, Bucket: world.bucket, Filter: bson.D{{Key: "city", Value: "Bergen"}}})
				if err != nil || filtered != int64(bergen) {
					t.Errorf("count of city=Bergen through %s at RF %d = %d, %v; want %d", id, rf, filtered, err, bergen)
				}
			}
		})
	}
}

// TestSlotCountIsServedOnThePeerDataChannel drives the SLOT_COUNT handler of one node: the slots it
// owns answer with the documents in them, a slot another node owns is refused with NOT_OWNER and a
// call at another epoch with STALE_EPOCH, and neither refusal is a number.
func TestSlotCountIsServedOnThePeerDataChannel(t *testing.T) {
	world := newCountWorld(t, 2, 40)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	n1 := world.c.Node("n1")
	var mine, theirs []uint16
	wantMine := int64(0)
	for _, id := range world.ids {
		owner, _, err := n1.Owner(ctx, world.database, world.bucket, id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatal(err)
		}
		slot := storage.SlotOf(storage.PlacementKey(world.database, world.bucket, encoded))
		if owner == "n1" {
			mine = append(mine, slot)
			wantMine++
		} else {
			theirs = append(theirs, slot)
		}
	}
	if len(mine) == 0 || len(theirs) == 0 {
		t.Fatalf("n1 owns %d and the others %d of the documents; the test needs both", len(mine), len(theirs))
	}

	kind, body, err := n1.ServeSlotCountForTest(ctx, wire.SlotCountCall{From: "n2", Database: world.database, Bucket: world.bucket, Slots: mine})
	if err != nil || kind != 0x11 {
		t.Fatalf("SLOT_COUNT of n1's own slots: kind 0x%02x, %v; want SLOT_COUNT_REPLY 0x11", kind, err)
	}
	reply, err := wire.DecodeSlotCountReply(body)
	if err != nil || reply.Count != wantMine {
		t.Fatalf("SLOT_COUNT of n1's own slots = %+v, %v; want %d", reply, err, wantMine)
	}

	for name, call := range map[string]struct {
		epoch uint64
		slots []uint16
		code  cluster.Code
	}{
		"a slot another node owns": {slots: theirs, code: cluster.CodeNotOwner},
		"another epoch":            {epoch: 1 << 40, slots: mine, code: cluster.CodeStaleEpoch},
	} {
		kind, body, err := n1.ServeSlotCountForTest(ctx, wire.SlotCountCall{From: "n2", Epoch: call.epoch, Database: world.database, Bucket: world.bucket, Slots: call.slots})
		if err != nil {
			t.Fatalf("SLOT_COUNT for %s: %v; want the refusal as a reply", name, err)
		}
		_, refusal := wire.DecodeForwardReadDocument(body)
		var coded *cluster.Error
		if kind != 0x11 || !errors.As(refusal, &coded) || coded.Code != call.code {
			t.Errorf("SLOT_COUNT for %s: kind 0x%02x, %v; want a 0x11 reply refusing with %v", name, kind, refusal, call.code)
		}
	}
}

// TestCountNeverAnswersAShortNumberWhenAnOwnerIsSilent stalls one node (its sockets stay open and
// it answers nothing): the count through another node must refuse and name that node, not return
// the documents of the nodes that did answer. The refusal says the node did not answer in time and
// that a large bucket can take longer, and does not tell the operator to replace a node that is
// merely slow (a finding filed against BUG-0849).
func TestCountNeverAnswersAShortNumberWhenAnOwnerIsSilent(t *testing.T) {
	const docs = 30
	world := newCountWorld(t, 2, docs)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	t.Cleanup(wire.SetCountOwnerTimeoutForTest(2 * time.Second))
	world.c.Stall("n3", true)
	t.Cleanup(func() { world.c.Stall("n3", false) })
	got, err := world.c.Node("n1").Count(ctx, wire.CountRequest{Database: world.database, Bucket: world.bucket})
	if err == nil {
		t.Fatalf("count with n3 silent = %d, nil; want a refusal naming n3", got)
	}
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("count with n3 silent: %v; want an UNAVAILABLE refusal", err)
	}
	for _, want := range []string{"n3", "did not answer within 2 s", "large bucket can take longer", "longer deadline", "'nodes'", "Nothing was returned"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "replace-node") {
		t.Errorf("the refusal tells the operator to replace a node that is only slow: %v", err)
	}
	world.c.Stall("n3", false)
	// While the slots n3 held settle, a refusal is the right answer; a number must be the whole.
	deadline := time.Now().Add(time.Minute)
	for {
		again, err := world.c.Node("n1").Count(ctx, wire.CountRequest{Database: world.database, Bucket: world.bucket})
		if err == nil && again == docs {
			return
		}
		if err == nil || time.Now().After(deadline) {
			t.Fatalf("count after n3 answers again = %d, %v; want %d", again, err, docs)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// TestACountWaitsLongerForAHealthyOwnerThanFiveSeconds: a scan grows with the owner's documents,
// so the bound on one owner is generous (a count of a large healthy bucket must not be refused as
// a dead owner); the caller's own deadline is the limit that matters.
func TestACountWaitsLongerForAHealthyOwnerThanFiveSeconds(t *testing.T) {
	if got := wire.CountOwnerTimeoutForTest(); got < 30*time.Second {
		t.Fatalf("a count gives one owner %s to answer; a scan of a large healthy bucket takes longer, so want at least 30 s", got)
	}
}
