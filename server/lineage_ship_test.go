package server

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Dispatch 9, step 9.2: the term on a shipped entry.

// replEntryBeforeTerms is a ReplEntry as the tree before dispatch 9 encoded it
// (46e5fc27): sequence 7, a put to bucket "q" with key "k", the owner's
// outcome "applied", and the payload of termZeroEntry.
const replEntryBeforeTerms = "a900000012736571000700000000000000106f700010000000026275636b657400020000007100056b65790001000000006b057061796c6f616400550000000055000000026461746162617365000400000061707000026275636b657400020000007100026b657900020000006b000364617461000c000000106e000100000000027772697465636f6e6365726e00010000000000106f776e65725f6f7574636f6d65000100000000"

// termZeroEntry is the entry replEntryBeforeTerms encodes, in term 0.
func termZeroEntry(t *testing.T) ReplEntry {
	t.Helper()
	payload, err := bson.Marshal(InsertRequest{Database: "app", Bucket: "q", Key: "k", Data: map[string]interface{}{"n": int32(1)}})
	if err != nil {
		t.Fatalf("encoding the payload: %v", err)
	}
	return ReplEntry{Seq: 7, Op: int32(transport.OpPut), Bucket: "q", Key: []byte("k"), Payload: payload, OwnerOutcome: ownerOutcomeApplied}
}

// TestAnEntryOfTermZeroEncodesAsItDidBefore: an entry of a bucket that
// predates this build ships in term 0, and is the bytes it was before the
// field existed. Guard: the term without omitempty.
func TestAnEntryOfTermZeroEncodesAsItDidBefore(t *testing.T) {
	want, err := hex.DecodeString(replEntryBeforeTerms)
	if err != nil {
		t.Fatalf("decoding the frozen bytes: %v", err)
	}
	encoded, err := bson.Marshal(termZeroEntry(t))
	if err != nil {
		t.Fatalf("encoding the entry: %v", err)
	}
	if !bytes.Equal(encoded, want) {
		t.Fatalf("an entry in term 0 encodes as\n%x\nbefore this build it encoded as\n%x", encoded, want)
	}
}

// bucketOutsideOf returns a bucket name the three-copy ring of addrs does not
// place on outside, so removing outside leaves its set as it was.
func bucketOutsideOf(t *testing.T, addrs []string, outside string) string {
	t.Helper()
	full, without := ring.New(3), ring.New(3)
	for _, id := range addrs {
		if err := full.AddNode(ring.Node{ID: id, Addr: id}); err != nil {
			t.Fatalf("building a ring: %v", err)
		}
		if id == outside {
			continue
		}
		if err := without.AddNode(ring.Node{ID: id, Addr: id}); err != nil {
			t.Fatalf("building a ring: %v", err)
		}
	}
	// Placed off the node and with the same set, owner first, once it is
	// removed: on a bounded-load ring the removal of a node outside a set can
	// still reorder it, and a bucket whose owner changes is refused while its
	// new owner takes it over (replication step 10b.3).
	for i := 0; i < 1000; i++ {
		name := fmt.Sprintf("termed%03d", i)
		set, err := full.Replicas(placementOf(testDatabase, name).encoded, 3)
		if err != nil {
			t.Fatalf("placing %s: %v", name, err)
		}
		after, err := without.Replicas(placementOf(testDatabase, name).encoded, 3)
		if err != nil {
			t.Fatalf("placing %s without %s: %v", name, outside, err)
		}
		if !nodeListed(set, outside) && slices.Equal(nodeIDs(set), nodeIDs(after)) {
			return name
		}
	}
	t.Fatalf("no bucket name of 1000 is placed off %s with the same set once it is removed", outside)
	return ""
}

// TestBucketOutsideOfRejectsAReorderedSet (BUG-0378): on these addresses the
// removal of the last node reorders termed006's set without removing it from
// the set, which moves the owner; an entry of the bucket is then stranded on
// the previous owner and a replay to a replica ships nothing (I-10).
// bucketOutsideOf must not return such a bucket: with the predicate that only
// checks the removed node is outside the set, termed006 is the first name it
// qualifies, and the term-stamp test finds its replay empty. It returns a
// bucket whose ordered set the removal leaves as it was instead. Guard: accept
// any bucket off the removed node.
func TestBucketOutsideOfRejectsAReorderedSet(t *testing.T) {
	addrs := []string{"127.0.0.1:48590", "127.0.0.1:33632", "127.0.0.1:43098", "127.0.0.1:38553"}
	outside := addrs[len(addrs)-1]
	full := ringWith(t, 3, addrs...)
	without := ringWith(t, 3, addrs[:len(addrs)-1]...)
	if keptInPlace(full, without, "termed006") {
		t.Fatal("test setup: the removal does not move termed006's owner on these addresses")
	}
	picked := bucketOutsideOf(t, addrs, outside)
	if !keptInPlace(full, without, picked) {
		t.Errorf("bucketOutsideOf returned %s, whose owner the removal of %s moves", picked, outside)
	}
}
