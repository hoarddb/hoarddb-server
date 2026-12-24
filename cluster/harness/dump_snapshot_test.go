package harness_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// snapshotClient drives one member's ring handler as one session user would: it holds the
// bucket's header, so it can build a RING_KEYED get, and sends every read with or without the
// dump snapshot it names.
type snapshotClient struct {
	t       *testing.T
	node    string
	handler transport.RequestHandler
	user    string
	header  wire.RingAdminReply
}

func newSnapshotClient(t *testing.T, c *harness.Cluster, node, user string) *snapshotClient {
	t.Helper()
	return newSnapshotClientOf(t, c, node, user, proofBucket)
}

// newSnapshotClientOf is newSnapshotClient for bucket of proofDB.
func newSnapshotClientOf(t *testing.T, c *harness.Cluster, node, user, bucket string) *snapshotClient {
	t.Helper()
	handler := dumpPinAdminHandler(t, c.Node(node))
	reply, refusal := dumpPinSend(t, handler, dumpPinUserCtx(t, user), wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: proofDB, Bucket: bucket})
	if refusal != nil {
		t.Fatalf("describing %s.%s on %s: %s: %s", proofDB, bucket, node, refusal.Code, refusal.Message)
	}
	return &snapshotClient{t: t, node: node, handler: handler, user: user, header: reply}
}

// fieldID is the id of the declared field named name; the test fails when there is none.
func (s *snapshotClient) fieldID(name string) uint16 {
	s.t.Helper()
	for _, field := range s.header.Fields {
		if field.Name == name {
			return field.ID
		}
	}
	s.t.Fatalf("the bucket described on %s declares no field %q: %+v", s.node, name, s.header.Fields)
	return 0
}

// storeRead sends a store list or store count of field of document id through the snapshot (nil
// reads the live store).
func (s *snapshotClient) storeRead(class byte, id string, field uint16, snapshot []byte) (wire.RingReply, *wire.RingError) {
	s.t.Helper()
	encID, err := store.EncodeComponent(id)
	if err != nil {
		s.t.Fatal(err)
	}
	read := &wire.RingRead{Class: class, BucketID: s.header.BucketID, DeclVersion: s.header.DeclVersion, SchemaVersionSeen: s.header.SchemaVersionSeen, EncID: encID, FieldID: field}
	if class == wire.RingClassStoreList {
		read.Limit = 100
	}
	copy(read.Options.Snapshot[:], snapshot)
	payload, err := wire.EncodeRingKeyed(wire.RingKeyedRequest{Read: read})
	if err != nil {
		s.t.Fatalf("encoding the store read 0x%02x of %s: %v", class, id, err)
	}
	return s.send(transport.OpRingKeyed, payload, fmt.Sprintf("store read 0x%02x of %s", class, id))
}

// storeList is the store field of document id through the snapshot, as key=v pairs in key order.
func (s *snapshotClient) storeList(id string, field uint16, snapshot []byte) ([]string, *wire.RingError) {
	s.t.Helper()
	reply, refusal := s.storeRead(wire.RingClassStoreList, id, field, snapshot)
	if refusal != nil {
		return nil, refusal
	}
	if len(reply.Keys) != len(reply.Elements) {
		s.t.Fatalf("the store list of %s through %s answered %d keys for %d elements", id, s.node, len(reply.Keys), len(reply.Elements))
	}
	pairs := make([]string, 0, len(reply.Elements))
	for i, element := range reply.Elements {
		pairs = append(pairs, reply.Keys[i]+"="+snapshotText(element, "v"))
	}
	return pairs, nil
}

// storeCount is how many elements the store field of document id holds through the snapshot.
func (s *snapshotClient) storeCount(id string, field uint16, snapshot []byte) (int64, *wire.RingError) {
	s.t.Helper()
	reply, refusal := s.storeRead(wire.RingClassStoreCount, id, field, snapshot)
	if refusal != nil {
		return 0, refusal
	}
	if reply.Count == nil {
		s.t.Fatalf("the store count of %s through %s answered no count", id, s.node)
	}
	return *reply.Count, nil
}

// snapshotText is the string member key of doc, or "" when it is absent or not a string.
func snapshotText(doc []byte, key string) string {
	text, _ := bson.Raw(doc).Lookup(key).StringValueOK()
	return text
}

// get reads document id through the snapshot (nil reads the live store) and returns its name
// field, "" when the document is absent, or the refusal.
func (s *snapshotClient) get(id string, snapshot []byte) (string, *wire.RingError) {
	s.t.Helper()
	encID, err := store.EncodeComponent(id)
	if err != nil {
		s.t.Fatal(err)
	}
	read := &wire.RingRead{Class: wire.RingClassGet, BucketID: s.header.BucketID, DeclVersion: s.header.DeclVersion, SchemaVersionSeen: s.header.SchemaVersionSeen, EncID: encID}
	copy(read.Options.Snapshot[:], snapshot)
	payload, err := wire.EncodeRingKeyed(wire.RingKeyedRequest{Read: read})
	if err != nil {
		s.t.Fatalf("encoding the get of %s: %v", id, err)
	}
	reply, refusal := s.send(transport.OpRingKeyed, payload, "get "+id)
	if refusal != nil {
		if refusal.Code == cluster.CodeNotFound {
			return "", nil
		}
		return "", refusal
	}
	if reply.Found != nil && !*reply.Found {
		return "", nil
	}
	if len(reply.Elements) != 1 {
		s.t.Fatalf("the get of %s through %s answered %d documents, want 1", id, s.node, len(reply.Elements))
	}
	return snapshotText(reply.Elements[0], "name"), nil
}

// list reads every document of the bucket this node's entry answers through the snapshot and
// returns them as id=name, sorted.
func (s *snapshotClient) list(snapshot []byte) ([]string, *wire.RingError) {
	s.t.Helper()
	return s.listOf(proofBucket, snapshot)
}

// listOf is list for bucket of proofDB.
func (s *snapshotClient) listOf(bucket string, snapshot []byte) ([]string, *wire.RingError) {
	s.t.Helper()
	limit := int32(1000)
	req := wire.RingListRequest{Database: proofDB, Bucket: bucket, Limit: &limit}
	copy(req.Options.Snapshot[:], snapshot)
	payload, err := wire.EncodeRingList(req)
	if err != nil {
		s.t.Fatalf("encoding the list: %v", err)
	}
	reply, refusal := s.send(transport.OpRingList, payload, "list")
	if refusal != nil {
		return nil, refusal
	}
	entries, err := cluster.DecodeEntries(reply.Entries)
	if err != nil {
		s.t.Fatalf("decoding the list page: %v", err)
	}
	var docs []string
	for _, entry := range entries {
		docs = append(docs, snapshotText(entry.Body, "_id_")+"="+snapshotText(entry.Body, "name"))
	}
	slices.Sort(docs)
	return docs, nil
}

func (s *snapshotClient) send(op transport.Opcode, payload []byte, what string) (wire.RingReply, *wire.RingError) {
	s.t.Helper()
	frame, err := s.handler(dumpPinUserCtx(s.t, s.user), transport.NewFrameWithID(op, [16]byte{0xD5, 0x01}, payload))
	if err != nil {
		s.t.Fatalf("sending the %s to %s: %v", what, s.node, err)
	}
	if frame.Opcode == transport.OpError {
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			s.t.Fatalf("decoding the %s refusal: %v", what, err)
		}
		return wire.RingReply{}, &refusal
	}
	reply, err := wire.DecodeRingReply(frame.Payload)
	if err != nil {
		s.t.Fatalf("decoding the %s reply from %s: %v", what, s.node, err)
	}
	return reply, nil
}

// snapshotWorld is dumpPinSetup with documents d0..d<count-1> named "before", one dump snapshot
// opened by ada through n1, and then every document renamed "after", d<count> inserted and d0
// deleted, so a read through the snapshot and a live read disagree on every document.
func snapshotWorld(t *testing.T, opts harness.Options, count int) (*harness.Cluster, []byte) {
	t.Helper()
	c, leader := dumpPinSetup(t, opts)
	node := c.Node(leader)
	for i := range count {
		if _, err := node.Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("d%d", i)}, {Key: "name", Value: "before"}}); err != nil {
			t.Fatalf("inserting d%d: %v", i, err)
		}
	}
	opened, refusal := dumpPinOpen(t, dumpPinAdminHandler(t, c.Node("n1")), dumpPinUserCtx(t, "ada"))
	if refusal != nil {
		t.Fatalf("dump_open by ada was refused %s: %s", refusal.Code, refusal.Message)
	}
	for i := range count {
		if _, err := node.Update(proofCtx(t), wire.UpdateRequest{Database: proofDB, Bucket: proofBucket, ID: fmt.Sprintf("d%d", i), Set: bson.D{{Key: "name", Value: "after"}}}); err != nil {
			t.Fatalf("renaming d%d: %v", i, err)
		}
	}
	if _, err := node.Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("d%d", count)}, {Key: "name", Value: "after"}}); err != nil {
		t.Fatalf("inserting d%d: %v", count, err)
	}
	if err := node.Delete(proofCtx(t), proofDB, proofBucket, "d0"); err != nil {
		t.Fatalf("deleting d0: %v", err)
	}
	return c, opened.Snapshot
}

// TestPinnedListAndGetSeeOneMomentPerNode: [GUARD a pinned list at each node and a pinned get
// through any node answer the store as it was at the open, with writes after it invisible, with
// cluster.stale_reads off and on].
func TestPinnedListAndGetSeeOneMomentPerNode(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale_reads=%t", stale), func(t *testing.T) {
			const count = 12
			c, snapshot := snapshotWorld(t, harness.Options{}, count)
			if stale {
				// Turned on after the open: a pin taken with it off must still answer the open's
				// moment once copies may answer unpinned reads themselves.
				if err := c.Node(c.AwaitLeader(10*time.Second)).SetBoolSetting(proofCtx(t), "stale_reads", true); err != nil {
					t.Fatalf("turning stale_reads on: %v", err)
				}
				c.AwaitConverged(10 * time.Second)
			}
			var union []string
			for _, id := range c.IDs() {
				client := newSnapshotClient(t, c, id, "ada")
				docs, refusal := client.list(snapshot)
				if refusal != nil {
					t.Fatalf("the pinned list at %s was refused %s: %s", id, refusal.Code, refusal.Message)
				}
				union = append(union, docs...)
				for i := range count + 1 {
					name, refusal := client.get(fmt.Sprintf("d%d", i), snapshot)
					if refusal != nil {
						t.Fatalf("the pinned get of d%d through %s was refused %s: %s", i, id, refusal.Code, refusal.Message)
					}
					want := "before"
					if i == count {
						want = ""
					}
					if name != want {
						t.Errorf("the pinned get of d%d through %s found %q, want %q (the document at the open)", i, id, name, want)
					}
				}
			}
			slices.Sort(union)
			var want []string
			for i := range count {
				want = append(want, fmt.Sprintf("d%d=before", i))
			}
			slices.Sort(want)
			if !slices.Equal(union, want) {
				t.Fatalf("the pinned lists of the three nodes hold %v, want each document once as it was at the open: %v", union, want)
			}
		})
	}
}

// TestPinnedGetBypassesTheReadCache: [GUARD a pinned get never answers from the document cache,
// which holds the latest committed body: with the cache on and warm with the renamed document,
// the pinned get still reads the snapshot].
func TestPinnedGetBypassesTheReadCache(t *testing.T) {
	c, snapshot := snapshotWorld(t, harness.Options{DocumentCacheMB: 8}, 3)
	for _, id := range c.IDs() {
		client := newSnapshotClient(t, c, id, "ada")
		for range 2 {
			if name, refusal := client.get("d1", nil); refusal != nil || name != "after" {
				t.Fatalf("PRECONDITION NOT REACHED: the live get of d1 through %s found %q, %v", id, name, refusal)
			}
		}
		name, refusal := client.get("d1", snapshot)
		if refusal != nil {
			t.Fatalf("the pinned get of d1 through %s was refused %s: %s", id, refusal.Code, refusal.Message)
		}
		if name != "before" {
			t.Fatalf("the pinned get of d1 through %s with the cache warm found %q, want \"before\"", id, name)
		}
	}
}

// TestPinnedReadAfterEpochMoveEnds: once the committed epoch moves (a fourth member is
// activated), a read through the snapshot at any node is refused as ended (or as a lost hold
// when a pair's hold exit during the join ended the pin first), and reads nothing. A refusal of
// the move itself (a lapsed lease, a node behind the membership change) is retried: it says
// nothing of the snapshot.
func TestPinnedReadAfterEpochMoveEnds(t *testing.T) {
	c, snapshot := snapshotWorld(t, harness.Options{Late: 1}, 3)
	before := c.Node("n1").State().Epoch
	c.ActivateWhileSeedingMoves(c.AddNode(), 10*time.Second, 90*time.Second)
	c.Await("the committed epoch to move", 30*time.Second, func() bool { return c.Node("n1").State().Epoch != before })
	c.AwaitConverged(10 * time.Second)
	settled := func(what string, read func() (string, *wire.RingError)) {
		t.Helper()
		var answer string
		var refusal *wire.RingError
		// Await gives up with Fatal; the last refusal is what says why the read never settled.
		defer func() {
			if t.Failed() && refusal != nil {
				t.Logf("%s after the epoch moved was last refused %s: %s", what, refusal.Code, refusal.Message)
			}
		}()
		c.Await(what+" to be answered or refused as ended", 30*time.Second, func() bool {
			answer, refusal = read()
			return refusal == nil || strings.Contains(refusal.Message, "is no longer held by node")
		})
		if refusal == nil {
			t.Errorf("%s after the epoch moved answered %q, want the snapshot refused as ended", what, answer)
		}
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		client := newSnapshotClient(t, c, id, "ada")
		settled("the pinned get through "+id, func() (string, *wire.RingError) { return client.get("d1", snapshot) })
		settled("the pinned list at "+id, func() (string, *wire.RingError) {
			docs, refusal := client.list(snapshot)
			return strings.Join(docs, " "), refusal
		})
	}
}

// TestPinnedReadForwardedAndDirectAgree: a pinned get sent to a node that holds no copy of the
// document is forwarded with the snapshot and answered from the owner's pin, the same answer the
// owner gives directly.
func TestPinnedReadForwardedAndDirectAgree(t *testing.T) {
	c, snapshot := snapshotWorld(t, harness.Options{}, 6)
	for i := 1; i < 6; i++ {
		id := fmt.Sprintf("d%d", i)
		owner, copies, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		outsider := ""
		for _, node := range c.IDs() {
			if !slices.Contains(copies, node) {
				outsider = node
			}
		}
		if outsider == "" {
			continue
		}
		direct, refusal := newSnapshotClient(t, c, owner, "ada").get(id, snapshot)
		if refusal != nil {
			t.Fatalf("the pinned get of %s at its owner %s was refused %s: %s", id, owner, refusal.Code, refusal.Message)
		}
		forwarded, refusal := newSnapshotClient(t, c, outsider, "ada").get(id, snapshot)
		if refusal != nil {
			t.Fatalf("the pinned get of %s through %s (no copy) was refused %s: %s", id, outsider, refusal.Code, refusal.Message)
		}
		if direct != "before" || forwarded != direct {
			t.Fatalf("the pinned get of %s found %q at the owner and %q forwarded, want \"before\" both", id, direct, forwarded)
		}
		return
	}
	t.Fatal("PRECONDITION NOT REACHED: no document of d1..d5 has a node without a copy")
}

// TestPinnedReadOfAnotherUserRefused: a read through ada's snapshot by bob is refused at every
// node, including one that forwards it; nothing is read and ada's pins are untouched.
func TestPinnedReadOfAnotherUserRefused(t *testing.T) {
	c, snapshot := snapshotWorld(t, harness.Options{}, 3)
	for _, id := range c.IDs() {
		client := newSnapshotClient(t, c, id, "bob")
		if name, refusal := client.get("d1", snapshot); refusal == nil || refusal.Code != cluster.CodePermissionDenied {
			t.Errorf("bob's pinned get through %s answered %q, %v, want PERMISSION_DENIED", id, name, refusal)
		}
		if docs, refusal := client.list(snapshot); refusal == nil || refusal.Code != cluster.CodePermissionDenied {
			t.Errorf("bob's pinned list at %s answered %v, %v, want PERMISSION_DENIED", id, docs, refusal)
		}
	}
	for _, id := range c.IDs() {
		if open := dumpPinOpenCount(c, id); open != 1 {
			t.Errorf("bob's reads changed node %s's pins to %d, want 1", id, open)
		}
	}
}

// TestPinnedReadAtAPinlessMemberRefused: a member that restarted after the open holds no pin,
// and a pinned read it would serve is refused as a snapshot it does not hold, never read from
// its live store.
func TestPinnedReadAtAPinlessMemberRefused(t *testing.T) {
	c, snapshot := snapshotWorld(t, harness.Options{}, 24)
	c.Kill("n2")
	c.Restart("n2")
	c.AwaitLeases(30 * time.Second)
	client := newSnapshotClient(t, c, "n2", "ada")
	c.Await("the restarted n2 to serve a live list", 30*time.Second, func() bool {
		_, refusal := client.list(nil)
		return refusal == nil
	})
	if docs, refusal := client.list(snapshot); refusal == nil || !strings.Contains(refusal.Message, "holds no snapshot") {
		t.Fatalf("the pinned list at the restarted n2 answered %v, %v, want SNAPSHOT_ENDED naming n2", docs, refusal)
	}
	owners := map[string]int{}
	for i := 1; i < 24; i++ {
		id := fmt.Sprintf("d%d", i)
		owner, _, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		owners[owner]++
		if owner != "n2" {
			continue
		}
		entry := newSnapshotClient(t, c, "n1", "ada")
		var name string
		var refusal *wire.RingError
		// "could not reach" is the data link to the restarted n2 in backoff: that says nothing of
		// the pin, so the get is asked again until it answers something else.
		c.Await("the pinned get through n1 to reach the restarted n2", 30*time.Second, func() bool {
			name, refusal = entry.get(id, snapshot)
			return refusal == nil || !strings.Contains(refusal.Message, "could not reach")
		})
		if refusal != nil && strings.Contains(refusal.Message, "holds no snapshot") {
			return
		}
		t.Fatalf("the pinned get of %s owned by the restarted n2 answered %q, %v, want SNAPSHOT_ENDED", id, name, refusal)
	}
	t.Fatalf("PRECONDITION NOT REACHED: the restarted n2 owns none of d1..d23 (owners %v)", owners)
}

// shelfBucket is the bucket TestPinnedStoreListAndCountSeeTheOpen keeps a hashStore in, next to
// proofBucket in proofDB, so the pin's database scope is the one the other tests use.
const shelfBucket = "shelves"

// TestPinnedStoreListAndCountSeeTheOpen: [GUARD a pinned store list and a pinned store count,
// entered at every node, answer each document's hashStore as it was at the open: a key put after
// the open is absent and a key replaced after it keeps its old element, while live reads see both].
func TestPinnedStoreListAndCountSeeTheOpen(t *testing.T) {
	const count = 12
	c, leader := dumpPinSetup(t, harness.Options{})
	node := c.Node(leader)
	if err := proofRetryTransient(c, func() error {
		_, err := node.CreateBucket(proofCtx(t), proofDB, shelfBucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "Tags", Type: "hashStore"})
		return err
	}); err != nil {
		t.Fatalf("creating %s: %v", shelfBucket, err)
	}
	c.AwaitLeases(30 * time.Second)
	put := func(id, key, v string) {
		t.Helper()
		if err := proofRetryTransient(c, func() error {
			return node.Put(proofCtx(t), wire.PutRequest{StoreTarget: wire.StoreTarget{Database: proofDB, Bucket: shelfBucket, ID: id, Field: "Tags"}, Key: key, Element: bson.D{{Key: "v", Value: v}}})
		}); err != nil {
			t.Fatalf("putting %s into %s.Tags: %v", key, id, err)
		}
	}
	for i := range count {
		id := fmt.Sprintf("s%d", i)
		if err := proofRetryTransient(c, func() error {
			_, err := node.Insert(proofCtx(t), proofDB, shelfBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "shelf"}})
			return err
		}); err != nil {
			t.Fatalf("inserting %s: %v", id, err)
		}
		put(id, "k0", "before")
	}
	opened, refusal := dumpPinOpen(t, dumpPinAdminHandler(t, c.Node("n1")), dumpPinUserCtx(t, "ada"))
	if refusal != nil {
		t.Fatalf("dump_open by ada was refused %s: %s", refusal.Code, refusal.Message)
	}
	for i := range count {
		id := fmt.Sprintf("s%d", i)
		put(id, "k0", "after")
		put(id, "k1", "after")
	}
	for _, entry := range c.IDs() {
		client := newSnapshotClientOf(t, c, entry, "ada", shelfBucket)
		tags := client.fieldID("Tags")
		for i := range count {
			id := fmt.Sprintf("s%d", i)
			pinned, refusal := client.storeList(id, tags, opened.Snapshot)
			if refusal != nil {
				t.Fatalf("the pinned store list of %s.Tags through %s was refused %s: %s", id, entry, refusal.Code, refusal.Message)
			}
			if want := []string{"k0=before"}; !slices.Equal(pinned, want) {
				t.Errorf("the pinned store list of %s.Tags through %s is %v, want %v (the store at the open)", id, entry, pinned, want)
			}
			total, refusal := client.storeCount(id, tags, opened.Snapshot)
			if refusal != nil {
				t.Fatalf("the pinned store count of %s.Tags through %s was refused %s: %s", id, entry, refusal.Code, refusal.Message)
			}
			if total != 1 {
				t.Errorf("the pinned store count of %s.Tags through %s is %d, want 1 (the store at the open)", id, entry, total)
			}
			live, refusal := client.storeList(id, tags, nil)
			if refusal != nil {
				t.Fatalf("the live store list of %s.Tags through %s was refused %s: %s", id, entry, refusal.Code, refusal.Message)
			}
			if want := []string{"k0=after", "k1=after"}; !slices.Equal(live, want) {
				t.Errorf("PRECONDITION NOT REACHED: the live store list of %s.Tags through %s is %v, want %v", id, entry, live, want)
			}
			if total, refusal := client.storeCount(id, tags, nil); refusal != nil || total != 2 {
				t.Errorf("PRECONDITION NOT REACHED: the live store count of %s.Tags through %s is %d (refusal %v), want 2", id, entry, total, refusal)
			}
		}
	}
}

// retryUnconfirmed is proofRetryTransient for a declaration write: it also sends again after
// UNAVAILABLE ("confirmed by 1 of 2 copies"), which a loaded host raises on a healthy cluster and
// whose text says to retry (see proofCreateBucket).
func retryUnconfirmed(c *harness.Cluster, send func() error) error {
	var last error
	for range 5 {
		last = proofRetryTransient(c, send)
		var refusal *cluster.Error
		if !errors.As(last, &refusal) || refusal.Code != cluster.CodeUnavailable {
			return last
		}
		c.AwaitLeases(30 * time.Second)
	}
	return last
}

// dropAndAwaitNameFree drops bucket of proofDB as a client's drop does, waits until its name is
// free and returns the id it had. The sweep visits every slot the node holds, which under the race
// detector outlasts proofCtx, so no request deadline bounds it. ada's snapshot, opened at n1, is
// kept alive meanwhile as a running dump does: it would otherwise end as idle after a minute.
func dropAndAwaitNameFree(t *testing.T, c *harness.Cluster, node *wire.Node, bucket string, snapshot []byte) (droppedID uint64) {
	t.Helper()
	if err := retryUnconfirmed(c, func() (err error) {
		droppedID, err = node.StartDropBucket(proofCtx(t), proofDB, bucket)
		return err
	}); err != nil {
		t.Fatalf("dropping %s: %v", bucket, err)
	}
	const keepaliveEvery = 10 * time.Second
	entry := dumpPinAdminHandler(t, c.Node("n1"))
	lastKeepalive := time.Now()
	c.Await("the name of the dropped bucket "+bucket+" to be free", 3*time.Minute, func() bool {
		if time.Since(lastKeepalive) >= keepaliveEvery {
			if _, refusal := dumpPinKeepalive(t, entry, dumpPinUserCtx(t, "ada"), snapshot); refusal != nil {
				t.Fatalf("the snapshot ended while %s was dropped: %s: %s", bucket, refusal.Code, refusal.Message)
			}
			lastKeepalive = time.Now()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := node.ClientBucket(ctx, proofDB, bucket)
		var refusal *cluster.Error
		return errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound
	})
	return droppedID
}

// TestPinnedListRefusesABucketMadeAfterTheOpen: [GUARD a pinned list by name never answers for a
// bucket the snapshot does not hold. One dropped and created again after the open has another id, so
// the snapshot holds nothing under it, and an empty page would record it as empty although it held
// documents at the open; one created after the open is the same case. Every node refuses both
// NOT_FOUND, naming the bucket, the pin stays held, and a bucket that was there still lists].
func TestPinnedListRefusesABucketMadeAfterTheOpen(t *testing.T) {
	const count = 12
	const keptBucket = "kept"
	c, leader := dumpPinSetup(t, harness.Options{})
	node := c.Node(leader)
	create := func(bucket string) (bucketID uint64) {
		t.Helper()
		if err := retryUnconfirmed(c, func() (err error) {
			bucketID, err = node.CreateBucket(proofCtx(t), proofDB, bucket, wire.Field{Name: "name", Type: "string"})
			return err
		}); err != nil {
			t.Fatalf("creating %s: %v", bucket, err)
		}
		return bucketID
	}
	create(keptBucket)
	for i := range count {
		for _, bucket := range []string{proofBucket, keptBucket} {
			if err := proofRetryTransient(c, func() error {
				_, err := node.Insert(proofCtx(t), proofDB, bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("d%d", i)}, {Key: "name", Value: "before"}})
				return err
			}); err != nil {
				t.Fatalf("inserting d%d into %s: %v", i, bucket, err)
			}
		}
	}
	opened, refusal := dumpPinOpen(t, dumpPinAdminHandler(t, c.Node("n1")), dumpPinUserCtx(t, "ada"))
	if refusal != nil {
		t.Fatalf("dump_open by ada was refused %s: %s", refusal.Code, refusal.Message)
	}
	listed := func(bucket string) (total int, refusals []*wire.RingError) {
		t.Helper()
		for _, id := range c.IDs() {
			docs, refusal := newSnapshotClientOf(t, c, id, "ada", bucket).listOf(bucket, opened.Snapshot)
			if refusal != nil {
				refusals = append(refusals, refusal)
			}
			total += len(docs)
		}
		return total, refusals
	}
	if total, refusals := listed(proofBucket); total != count || len(refusals) != 0 {
		t.Fatalf("PRECONDITION NOT REACHED: before the drop the pinned lists hold %d documents (refusals %v), want %d", total, refusals, count)
	}
	droppedID := dropAndAwaitNameFree(t, c, node, proofBucket, opened.Snapshot)
	if recreatedID := create(proofBucket); recreatedID == droppedID {
		t.Fatalf("PRECONDITION NOT REACHED: %s was created again under its old id %016x, want a new one", proofBucket, droppedID)
	}
	const freshBucket = "fresh"
	create(freshBucket)
	for _, bucket := range []string{proofBucket, freshBucket} {
		total, refusals := listed(bucket)
		if total != 0 || len(refusals) != len(c.IDs()) {
			t.Errorf("the pinned lists of %s, made after the open, answered %d documents and %d refusals over %d nodes, want every node to refuse", bucket, total, len(refusals), len(c.IDs()))
		}
		for _, refusal := range refusals {
			if refusal.Code != cluster.CodeNotFound || !strings.Contains(refusal.Message, `"`+bucket+`"`) || !strings.Contains(refusal.Message, "is not in dump snapshot") {
				t.Errorf("the pinned list of %s was refused %s: %s, want NOT_FOUND saying the bucket is not in the snapshot", bucket, refusal.Code, refusal.Message)
			}
		}
	}
	if total, refusals := listed(keptBucket); total != count || len(refusals) != 0 {
		t.Errorf("the pinned lists of %s, which was there at the open, hold %d documents (refusals %v), want %d and the pin still held", keptBucket, total, refusals, count)
	}
}
