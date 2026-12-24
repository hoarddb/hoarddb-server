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
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1191 (BUG-1186): a list or count sends its filter to every slot owner, and each owner judges the
// filter's names by its own declaration. The entry node here is current; the owner is not.

// bug1186VouchRefusalBound is how long the leader may take to refuse a count whose filter field only the
// lagging declaration holder knows: the vouched read waits vouchWait (500 ms, unexported in package wire)
// and refuses; the slack covers a loaded host and the frame's own work.
const bug1186VouchRefusalBound = 500*time.Millisecond + 2*time.Second

// TestFilteredScanThroughLaggingOwner: the entry node (the leader) has applied the alter and a slot
// owner has not applied it (bump held) or has not published it. A count and a list with a filter on the
// new field wait for the owner and answer. Red on unfixed next: FIELD_TYPE from the owner, at once.
// [BREAK: no catch-up in the scanner; BREAK: catch-up without reading the declaration again]
func TestFilteredScanThroughLaggingOwner(t *testing.T) {
	verbs := []struct {
		name string
		// entry is the node the request is sent to, given the node that is behind. A count fans out to every
		// slot owner, so it goes through the current leader; a list reads the slots of the node it is sent
		// to, so it goes to the node that is behind, which is then its own slot owner.
		entry func(rig bug1180Rig, behind string) string
		send  func(front *bug1186Front, node string, filter []byte, rig bug1180Rig) error
	}{
		{"count", func(rig bug1180Rig, _ string) string { return rig.leaderID }, func(front *bug1186Front, node string, filter []byte, rig bug1180Rig) error {
			reply, err := front.count(context.Background(), node, wireCount(rig, filter))
			if err != nil {
				return err
			}
			if reply.Count == nil || *reply.Count != 0 {
				return fmt.Errorf("the count is %v, want 0 (no document has the field)", reply.Count)
			}
			return nil
		}},
		{"list", func(_ bug1180Rig, behind string) string { return behind }, func(front *bug1186Front, node string, filter []byte, rig bug1180Rig) error {
			_, err := front.list(context.Background(), node, wireList(rig, filter))
			return err
		}},
	}
	// The node that is behind either holds the bucket's declaration (its copy is rewritten before the
	// bump) or does not (its cached declaration is older than the alter).
	behindNodes := []struct {
		name string
		id   func(rig bug1180Rig) string
	}{
		{"declaration holder", func(rig bug1180Rig) string { return rig.owner }},
		{"other node", func(rig bug1180Rig) string { return rig.coordinator }},
	}
	for _, row := range bug1186Holds {
		for _, behind := range behindNodes {
			for _, verb := range verbs {
				t.Run(row.name+"/"+behind.name+"/"+verb.name, func(t *testing.T) {
					rig := newBug1180Rig(t)
					rig.c.AwaitConverged(20 * time.Second)
					front := newBug1186Front(t, rig)
					const field = "Scanq"
					lagging := behind.id(rig)
					// A scan of every owner before the alter, so each caches the declaration it will be behind with.
					for _, id := range rig.c.IDs() {
						if _, err := front.list(context.Background(), id, wireList(rig, nil)); err != nil {
							t.Fatalf("warming the declaration cache of %s: %v", id, err)
						}
					}
					if _, err := front.count(context.Background(), rig.leaderID, wireCount(rig, nil)); err != nil {
						t.Fatal(err)
					}
					release := rig.alterBehindEntry(t, row.hold, lagging, field)
					filter, err := bson.Marshal(bson.D{{Key: field, Value: "x"}})
					if err != nil {
						t.Fatal(err)
					}
					if lagging == rig.owner && verb.name == "count" {
						// The count's entry is the leader, and the table of the new filter field is the lagging
						// node's own: the leader is refused it (DECL_UNAVAILABLE, BUG-1050) until that node has
						// published the version, so the owner is never asked to catch up in this row. The
						// refusal and the answer after the release are what is left to assert; the owner's own
						// catch-up is the "other node" rows and the list row.
						asked := time.Now()
						err := verb.send(front, verb.entry(rig, lagging), filter, rig)
						if took := time.Since(asked); took > bug1186VouchRefusalBound {
							t.Errorf("the refusal took %v, over %v: the vouched read of the lagging holder is bounded by vouchWait", took, bug1186VouchRefusalBound)
						}
						requireRefusal(t, "a count whose filter field only the lagging declaration holder knows", err, cluster.CodeDeclUnavailable, rig.owner)
						release()
						rig.c.Await("the count answers once the declaration holder has published", 30*time.Second, func() bool {
							return verb.send(front, verb.entry(rig, lagging), filter, rig) == nil
						})
						return
					}
					owner := rig.c.Node(lagging)
					before := owner.ReadIndexAsks()
					done := bug1186Async(func() error { return verb.send(front, verb.entry(rig, lagging), filter, rig) })
					requireWaitsForNode(t, owner, before, done)
					release()
					if err := <-done; err != nil {
						t.Errorf("%s with a filter on the new field through the current node, after the owner caught up: %v", verb.name, err)
					}
				})
			}
		}
	}
}

// TestScanRefusalNamesTheBucket: a filter on a field no declaration has is refused with the database
// and bucket named, never their ids, and only after the owners that were asked have each taken at most
// one read-index round (the refusal is true because they caught up first). [BREAK: the entry node
// passes an id-worded owner refusal through]
func TestScanRefusalNamesTheBucket(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(20 * time.Second)
	front := newBug1186Front(t, rig)
	filter, err := bson.Marshal(bson.D{{Key: "Nopeq", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	before := map[string]int64{}
	for _, id := range rig.c.IDs() {
		before[id] = rig.c.Node(id).ReadIndexAsks()
	}
	_, err = front.count(context.Background(), rig.leaderID, wireCount(rig, filter))
	requireRefusal(t, "count with an undeclared filter field", err, cluster.CodeFieldType,
		`field "Nopeq"`, bug1180DB+"."+rig.bucket)
	if text := err.Error(); strings.Contains(text, fmt.Sprintf("%d.", rig.dbID)) || strings.Contains(text, "#") {
		t.Errorf("the refusal prints ids where names belong: %s", text)
	}
	total := int64(0)
	for _, id := range rig.c.IDs() {
		asks := rig.c.Node(id).ReadIndexAsks() - before[id]
		total += asks
		if asks > 1 {
			t.Errorf("%s took %d read-index rounds for one refused scan, want at most 1", id, asks)
		}
	}
	if total == 0 {
		t.Error("the refusal was given with no owner having caught up with the cluster first")
	}
}

func wireCount(rig bug1180Rig, filter []byte) wire.RingCountRequest {
	return wire.RingCountRequest{Database: bug1180DB, Bucket: rig.bucket, Filter: filter}
}

func wireList(rig bug1180Rig, filter []byte) wire.RingListRequest {
	return wire.RingListRequest{Database: bug1180DB, Bucket: rig.bucket, Filter: filter}
}

// TestBogusFilterCountCostsOneRound: a count whose filter names a field no declaration has is judged by
// the entry node before it fans out, so the cluster takes one read-index round for it, not one per owner.
// [BREAK: the entry node's own judge of the filter removed from serveCount]
func TestBogusFilterCountCostsOneRound(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(20 * time.Second)
	front := newBug1186Front(t, rig)
	filter, err := bson.Marshal(bson.D{{Key: "Nopeq", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	before := map[string]int64{}
	for _, id := range rig.c.IDs() {
		before[id] = rig.c.Node(id).ReadIndexAsks()
	}
	_, err = front.count(context.Background(), rig.leaderID, wireCount(rig, filter))
	requireRefusal(t, "count with an undeclared filter field", err, cluster.CodeFieldType, `field "Nopeq"`, bug1180DB+"."+rig.bucket)
	total := int64(0)
	for _, id := range rig.c.IDs() {
		total += rig.c.Node(id).ReadIndexAsks() - before[id]
	}
	if total != 1 {
		t.Errorf("one refused count took %d read-index rounds across the cluster, want 1", total)
	}
}

// TestInProcessListAndCountKeepNoCatchUpTag: Node.ListPage and Node.Count are the in-process entries, with
// no catch-up of their own; the refusal of an undeclared name they return is the bare refusal, never the
// tag the ring wrappers read, so nothing outside the package sees it.
// [BREAK: bareRefusal removed from listPage]
func TestInProcessListAndCountKeepNoCatchUpTag(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(20 * time.Second)
	node := rig.c.Node(rig.leaderID)
	filter := bson.D{{Key: "Nopeq", Value: "x"}}
	_, listFields := node.ListPage(context.Background(), wire.ListPageRequest{Database: bug1180DB, Bucket: rig.bucket, Fields: []string{"Nopeq"}})
	_, listFilter := node.ListPage(context.Background(), wire.ListPageRequest{Database: bug1180DB, Bucket: rig.bucket, Filter: filter})
	_, count := node.Count(context.Background(), wire.CountRequest{Database: bug1180DB, Bucket: rig.bucket, Filter: filter})
	for name, err := range map[string]error{"list fields": listFields, "list filter": listFilter, "count": count} {
		if err == nil || !strings.Contains(err.Error(), `field "Nopeq" is not declared`) {
			t.Errorf("%s: want the refusal, got %v", name, err)
		}
		for chain := err; chain != nil; chain = errors.Unwrap(chain) {
			if strings.Contains(fmt.Sprintf("%T", chain), "undeclaredName") {
				t.Errorf("%s: the catch-up tag %T left the node", name, chain)
			}
		}
	}
}
