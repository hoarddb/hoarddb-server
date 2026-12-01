package harness_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The read cache on a real cluster (read-cache build doc, S6): the pieces of the invalidation
// that only a cluster has, the copy's apply, a reseed and a range that moves away. Each runs
// with a document cache on every node.

// cachedName is the name field of a document the harness's bucket declares.
func cachedName(t *testing.T, doc wire.Document) string {
	t.Helper()
	name, err := bson.Raw(doc.Body).LookupErr("name")
	if err != nil {
		t.Fatalf("the body %x has no name: %v", doc.Body, err)
	}
	return name.StringValue()
}

// transientRefusal says a refusal is the cluster still settling, which a read is asked again for.
func transientRefusal(err error) bool {
	var coded *cluster.Error
	return errors.As(err, &coded) && (coded.Code == cluster.CodeUnavailable || coded.Code == cluster.CodeNoQuorum || coded.Code == cluster.CodeLeaseLapsed)
}

// localRead reads id through node with the local flag until a copy answers (Served local), or
// fails the test after 20 seconds. A refusal that is the cluster settling is asked again.
func localRead(t *testing.T, c *harness.Cluster, node, id string) wire.Document {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		doc, err := c.Node(node).GetLocal(proofCtx(t), proofDB, proofBucket, id)
		if err != nil && !transientRefusal(err) {
			t.Fatalf("local read of %s on %s: %v", id, node, err)
		}
		if err == nil && doc.Served == "local" {
			return doc
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never answered a local read of %s from its copy (last: served %q, err %v)", node, id, doc.Served, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// warmOn reads id locally on node until the cache has answered it at least twice.
func warmOn(t *testing.T, c *harness.Cluster, node, id, wantName string) {
	t.Helper()
	before, _ := c.Node(node).DocumentCacheStats()
	for range 3 {
		if got := cachedName(t, localRead(t, c, node, id)); got != wantName {
			t.Fatalf("%s reads %s as %q before the write, want %q", node, id, got, wantName)
		}
	}
	if after, _ := c.Node(node).DocumentCacheStats(); after.Hits < before.Hits+2 {
		t.Fatalf("%s did not serve %s from its cache: hits %d to %d", node, id, before.Hits, after.Hits)
	}
}

// TestCopyApplyInvalidatesTheCopysCache: a copy that answered a document from its cache answers
// the owner's next version as soon as the copy has applied it. The copy's apply is an ordinary
// commit on that node's store; with its observer missing the copy would serve the old version for
// ever.
func TestCopyApplyInvalidatesTheCopysCache(t *testing.T) {
	c := proofSetup(t, harness.Options{DocumentCacheMB: 8})
	id, owner, copyNode, _ := proofID(t, c, "ca")
	if _, err := c.Node(owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "v1"}}); err != nil {
		t.Fatalf("insert through the owner %s: %v", owner, err)
	}
	warmOn(t, c, copyNode, id, "v1")
	if _, err := c.Node(owner).Update(proofCtx(t), wire.UpdateRequest{Database: proofDB, Bucket: proofBucket, ID: id, Set: bson.D{{Key: "name", Value: "v2"}}}); err != nil {
		t.Fatalf("update through the owner %s: %v", owner, err)
	}
	c.Await("the copy to apply the update", 15*time.Second, func() bool {
		doc, found, err := c.Node(copyNode).LocalDocument(proofCtx(t), proofDB, proofBucket, id)
		return err == nil && found && fmt.Sprint(doc.Fields) == fmt.Sprint(wantFieldsOf(t, c, owner, id))
	})
	if got := cachedName(t, localRead(t, c, copyNode, id)); got != "v2" {
		t.Fatalf("the copy %s answers %q from its cache after it applied the update, want v2", copyNode, got)
	}
}

// wantFieldsOf is the fields the owner's store holds for id.
func wantFieldsOf(t *testing.T, c *harness.Cluster, owner, id string) any {
	t.Helper()
	doc, found, err := c.Node(owner).LocalDocument(proofCtx(t), proofDB, proofBucket, id)
	if err != nil || !found {
		t.Fatalf("the owner %s lost %s: found %v err %v", owner, id, found, err)
	}
	return doc.Fields
}

// TestReseededPairNeverServesPreSeedState: a copy warm on a document falls past the owner's log,
// is reseeded, and then answers the owner's version of it. The reseed's reset and its chunks are
// commits on the copy's store; the entry it filled before the cut is gone with them.
func TestReseededPairNeverServesPreSeedState(t *testing.T) {
	c := proofSetup(t, harness.Options{Seed: wire.SeedOptions{ChunkEntries: 2}, DocumentCacheMB: 8})
	seed, owner, copyNode, _ := proofID(t, c, "rs")
	ids := reseedIDsInOneSlot(t, seed, 2*reseedWindow+8)
	slot, err := wire.PlacementOf(proofDB, proofBucket, seed)
	if err != nil {
		t.Fatal(err)
	}
	dbID := uint64(c.Node(owner).State().Databases[0].ID)
	c.AwaitLeases(30 * time.Second)
	c.SmallLogSegments(owner, 512)

	insert := func(id, name string, options ...wire.WriteOption) wire.Inserted {
		t.Helper()
		got, err := c.Node(owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: name}}, options...)
		if err != nil {
			t.Fatalf("insert of %s through the owner %s: %v (background: %v)", id, owner, err, c.BackgroundErrors())
		}
		return got
	}
	if first := insert(ids[0], "v1"); first.Outcome != machine.OutcomeApplied || first.CopiesConfirmed != 2 {
		t.Fatalf("the first write: outcome %v copies_confirmed %d, want applied and 2", first.Outcome, first.CopiesConfirmed)
	}
	warmOn(t, c, copyNode, ids[0], "v1")

	// The cut: the owner's pushes to the copy stop, the owner moves the document on and runs past
	// the window, and its log is cut below what the copy needs.
	c.DropChannel(owner, copyNode, transport.ChannelData, 1<<20)
	if _, err := c.Node(owner).Update(proofCtx(t), wire.UpdateRequest{Database: proofDB, Bucket: proofBucket, ID: ids[0], Set: bson.D{{Key: "name", Value: "v2"}}}, wire.WithConcern(machine.ConcernOne)); err != nil {
		t.Fatalf("update through the owner %s: %v", owner, err)
	}
	for _, id := range ids[1 : 2*reseedWindow+4] {
		insert(id, "Ada "+id, wire.WithConcern(machine.ConcernOne))
	}
	assertCopyStaysActive(t, c, owner, copyNode, seed)
	if err := c.TruncateLogBelow(owner, math.MaxUint64); err != nil {
		t.Fatalf("truncating the owner's log: %v", err)
	}
	c.DelayChannel(copyNode, owner, transport.ChannelSeed, 800*time.Millisecond)
	c.DropChannel(owner, copyNode, transport.ChannelData, 0)
	insert(ids[2*reseedWindow+4], "Ada")
	c.Await("the copy's record to go back to seeding", 30*time.Second, func() bool {
		return c.Node(copyNode).SlotRecordState(slot, dbID) == machine.SlotSeeding
	})
	c.DelayChannel(copyNode, owner, transport.ChannelSeed, 0)
	c.Await("the copy's pair to be ready again", 60*time.Second, func() bool {
		return c.Node(copyNode).SlotRecordState(slot, dbID) == machine.SlotReady
	})
	if got := cachedName(t, localRead(t, c, copyNode, ids[0])); got != "v2" {
		t.Fatalf("the reseeded copy %s answers %q for %s, want the owner's v2", copyNode, got, ids[0])
	}
}

// joinedWarmCluster is three nodes at RF 2 with a cache each and every document warmed on both
// the node that owns it and the node that holds its copy, then a fourth node added and settled.
// It returns the documents, the nodes each was warm on before the join and the node added.
func joinedWarmCluster(t *testing.T) (c *harness.Cluster, ids []string, warmedOn map[string][]string, added string) {
	t.Helper()
	c, ids = t3Cluster(t, 2, 40, harness.Options{Seed: wire.SeedOptions{SlotsInFlight: 8, ChunkEntries: 2}, DocumentCacheMB: 8})
	warmedOn = map[string][]string{}
	for _, id := range ids {
		owner, copies, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := c.Node(owner).Get(proofCtx(t), proofDB, proofBucket, id); err != nil {
				t.Fatalf("warming %s on its owner %s: %v", id, owner, err)
			}
		}
		warmedOn[id] = append(warmedOn[id], owner)
		for _, holder := range copies {
			if holder != owner {
				localRead(t, c, holder, id)
				warmedOn[id] = append(warmedOn[id], holder)
			}
		}
	}
	added = c.AddNode()
	c.ActivateWhileSeedingMoves(added, 90*time.Second, 240*time.Second)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(20 * time.Second)
	return c, ids, warmedOn, added
}

// handedOff retries op for as long as the cluster says a handoff or a lease is still settling.
func handedOff(t *testing.T, c *harness.Cluster, what string, op func() error) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		err := op()
		if err == nil {
			return
		}
		var coded *cluster.Error
		settling := harness.IsTransientRefusal(err) || (errors.As(err, &coded) && strings.Contains(coded.Message, "handoff"))
		if !settling || time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// TestLostOwnershipForwardsDespiteAWarmEntry: a node that owned a document and answered it from
// its cache, and no longer owns it after a join, sends the read to the new owner: the gate runs
// above the cache, so an entry that outlives the ownership is never what answers.
func TestLostOwnershipForwardsDespiteAWarmEntry(t *testing.T) {
	c, ids, warm, _ := joinedWarmCluster(t)
	moved := 0
	for _, id := range ids {
		newOwner, _, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		oldOwner := warm[id][0]
		if newOwner == oldOwner {
			continue
		}
		moved++
		handedOff(t, c, "update of "+id+" through its new owner "+newOwner, func() error {
			_, err := c.Node(newOwner).Update(proofCtx(t), wire.UpdateRequest{Database: proofDB, Bucket: proofBucket, ID: id, Set: bson.D{{Key: "name", Value: "moved " + id}}})
			return err
		})
		var doc wire.Document
		handedOff(t, c, "read of "+id+" through its former owner "+oldOwner, func() error {
			var err error
			doc, err = c.Node(oldOwner).Get(proofCtx(t), proofDB, proofBucket, id)
			return err
		})
		if got := cachedName(t, doc); got != "moved "+id {
			t.Fatalf("the former owner %s answers %q for %s from its warm entry, want %q from the new owner %s", oldOwner, got, id, "moved "+id, newOwner)
		}
	}
	if moved == 0 {
		t.Fatal("no warmed document changed owner in the join; the test proves nothing")
	}
}

// TestRetiredRangeLeavesNoWarmEntries: after a join a node no longer holds the slots that moved
// off it, and the sweep that deletes them is a commit like any other: the entries of the
// documents in them leave its cache with the keys. What a node still holds keeps its entry.
func TestRetiredRangeLeavesNoWarmEntries(t *testing.T) {
	c, ids, warm, _ := joinedWarmCluster(t)
	wantEntries := map[string]int64{}
	dropped := 0
	for _, id := range ids {
		owner, copies, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		holders := append([]string{owner}, copies...)
		for _, node := range warm[id] {
			if slices.Contains(holders, node) {
				wantEntries[node]++
			} else {
				dropped++
			}
		}
	}
	if dropped == 0 {
		t.Fatal("no node dropped a warmed document in the join; the test proves nothing")
	}
	c.Await("every node's cache to hold only the warmed documents it still has", 150*time.Second, func() bool {
		for _, node := range c.IDs() {
			stats, on := c.Node(node).DocumentCacheStats()
			if !on || stats.Entries != wantEntries[node] {
				return false
			}
		}
		return true
	})
}
