package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The warm tests run one set of operations against two single nodes, one with a document cache
// and one without, and require every read to answer the same bytes. A stale entry shows as a
// difference the cache-off node does not have (read-cache build doc, S4).

const warmBucket = "Warm"

var warmFields = []Field{
	{Name: "Name", Type: "string"}, {Name: "Age", Type: "int"},
	{Name: "Queue", Type: "fifoStore"}, {Name: "Stack", Type: "lifoStore"}, {Name: "Table", Type: "hashStore"},
	{Name: "Tree", Type: "btreeStore"}, {Name: "Heap", Type: "heapStore"}, {Name: "Files", Type: "blobStore"},
}

// warmPair is the same bucket on a node with a 8 MB document cache and on one without.
type warmPair struct {
	cached, plain *readCacheGoldenWorld
}

func newWarmPair(t *testing.T) warmPair {
	t.Helper()
	return warmPair{
		cached: newReadCacheWorld(t, 8, warmBucket, ExpireSpec{}, warmFields...),
		plain:  newReadCacheWorld(t, 0, warmBucket, ExpireSpec{}, warmFields...),
	}
}

func (p warmPair) each(do func(w *readCacheGoldenWorld)) {
	do(p.cached)
	do(p.plain)
}

// cacheStats is the cached node's counters.
func (p warmPair) cacheStats() docCacheStats { return p.cached.env.node.docCache.stats() }

// rawRead sends a get, or a get_fields when fields are named, and returns the reply frame's
// payload with its opcode, so a refusal is compared as well as an answer.
func (w *readCacheGoldenWorld) rawRead(t *testing.T, id string, fields ...string) string {
	t.Helper()
	read := w.goldenRead(t, id, fields...)
	payload, err := EncodeRingKeyed(RingKeyedRequest{Read: &read})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := w.handler(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatalf("reading %s: %v", id, err)
	}
	return replyText(frame)
}

// replyText is a reply frame as text: the opcode and the raw payload, so a substring of a
// document body can be looked for in it.
func replyText(frame *transport.Frame) string {
	return fmt.Sprintf("%s\n%s", frame.Opcode, frame.Payload)
}

// datetimeValue is a stored datetime scalar: the BSON type byte and milliseconds since the epoch.
func datetimeValue(at time.Time) []byte {
	return binary.LittleEndian.AppendUint64([]byte{0x09}, uint64(at.UnixMilli()))
}

// warmReads is every read shape of one document: unprojected and each projection.
func warmReads(t *testing.T, w *readCacheGoldenWorld, id string) []string {
	t.Helper()
	return []string{w.rawRead(t, id), w.rawRead(t, id, "Name"), w.rawRead(t, id, "Age"), w.rawRead(t, id, "Age", "Name")}
}

// requireSameReads fails unless both nodes answer every read shape of id identically, and
// returns the answers.
func (p warmPair) requireSameReads(t *testing.T, step, id string) []string {
	t.Helper()
	got, want := warmReads(t, p.cached, id), warmReads(t, p.plain, id)
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: read shape %d of %s differs between the cached node and the cache-off node:\ncached\n%s\ncache-off\n%s", step, i, id, got[i], want[i])
		}
	}
	return got
}

// send writes ops as single frames, or as one RING_BATCH frame, and fails unless each applied.
func (w *readCacheGoldenWorld) send(t *testing.T, batched bool, ops ...RingKeyedRequest) []RingReply {
	t.Helper()
	ctx := context.Background()
	if batched {
		payload, err := EncodeRingBatch(RingBatchRequest{Ops: ringBatchOpsOf(ops...)})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := w.handler(ctx, transport.NewFrameWithID(transport.OpRingBatch, u66ID(), payload))
		if err != nil {
			t.Fatal(err)
		}
		reply := ringBatchReply(t, frame, len(ops))
		replies := make([]RingReply, 0, len(ops))
		for i, answer := range reply.Answers {
			if answer.Reply == nil || answer.Reply.WriteOutcome != "applied" {
				t.Fatalf("batched op %d answered %+v, want applied", i, answer)
			}
			replies = append(replies, *answer.Reply)
		}
		return replies
	}
	replies := make([]RingReply, 0, len(ops))
	for i, op := range ops {
		payload, err := EncodeRingKeyed(op)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := w.handler(ctx, transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
		if err != nil {
			t.Fatal(err)
		}
		reply := u66Reply(t, frame)
		if reply.WriteOutcome != "applied" {
			t.Fatalf("op %d answered %+v, want applied", i, reply)
		}
		replies = append(replies, reply)
	}
	return replies
}

// Operation builders. Each returns a keyed write for document id.

func (w *readCacheGoldenWorld) opDoc(t *testing.T, class byte, id, name string) RingKeyedRequest {
	return w.env.doc(t, class, id, name)
}

func (w *readCacheGoldenWorld) opDelete(t *testing.T, id string) RingKeyedRequest {
	op := w.env.header()
	op.Class, op.EncID = cluster.OpDelete, u66EncID(t, id)
	return RingKeyedRequest{Op: op}
}

func (w *readCacheGoldenWorld) opUpdate(t *testing.T, id string, code byte, field string, value []byte) RingKeyedRequest {
	return w.env.update(t, id, cluster.FieldOp{FieldID: w.env.fieldID(t, field), OpCode: code, Value: value})
}

func (w *readCacheGoldenWorld) opVerb(t *testing.T, id, field string, verb byte, build func() ([]byte, error)) RingKeyedRequest {
	var arg []byte
	if build != nil {
		arg = u66Arg(t, build)
	}
	return w.env.verb(t, id, field, verb, arg)
}

func (w *readCacheGoldenWorld) opPush(t *testing.T, id, field, label string) RingKeyedRequest {
	return w.opVerb(t, id, field, cluster.VerbPush, func() ([]byte, error) { return encodeElementArg(u66Item(t, label)) })
}

func (w *readCacheGoldenWorld) opPut(t *testing.T, id, field, key string) RingKeyedRequest {
	return w.opVerb(t, id, field, cluster.VerbPut, func() ([]byte, error) { return encodePutArg(key, u66Item(t, key)) })
}

func (w *readCacheGoldenWorld) opLease(t *testing.T, class byte, id string, length int64) RingKeyedRequest {
	op := w.env.header()
	op.Class, op.EncID, op.Until = class, u66EncID(t, id), length
	op.Fields = []cluster.FieldOp{{FieldID: w.env.fieldID(t, "Queue")}}
	copy(op.LeaseID[:], w.lease[:])
	return RingKeyedRequest{Op: op}
}

func (w *readCacheGoldenWorld) opClaim(t *testing.T, id string) RingKeyedRequest {
	op := w.env.header()
	op.Class, op.EncID, op.Count = cluster.OpClaim, u66EncID(t, id), 1
	op.Fields = []cluster.FieldOp{{FieldID: w.env.fieldID(t, "Queue")}}
	return RingKeyedRequest{Op: op}
}

// seedWarmDocument writes document id with elements in every store, as single frames.
func seedWarmDocument(t *testing.T, w *readCacheGoldenWorld, id string) {
	t.Helper()
	insert := w.opDoc(t, cluster.OpInsert, id, "Ada")
	insert.Op.Fields = append(insert.Op.Fields, cluster.FieldOp{FieldID: w.env.fieldID(t, "Age"), Value: intValue(1)})
	w.send(t, false, insert,
		w.opPush(t, id, "Queue", "q1"), w.opPush(t, id, "Queue", "q2"), w.opPush(t, id, "Stack", "s1"),
		w.opPut(t, id, "Table", "k1"), w.opPut(t, id, "Tree", "k1"),
		w.opVerb(t, id, "Heap", cluster.VerbPush, func() ([]byte, error) { return encodeHeapPushArg(5, "h1", u66Item(t, "h1")) }))
	// A claim, so the lease rows have a lease of their own to act on.
	w.lease = [16]byte(w.send(t, false, w.opClaim(t, id))[0].Lease)
	w.send(t, false, w.opLease(t, cluster.OpRelease, id, 0))
	w.lease = [16]byte(w.send(t, false, w.opClaim(t, id))[0].Lease)
}

// The Files field is a blobStore: the ring refuses push, pop, put and take on it ("a blobStore
// takes count; none of push, pop, peek, list, nearest, put or take in this build"), so no ring
// write reaches a blob's state key and no row can be written for it. It stays declared so every
// read of the matrix runs over a table that holds one.

// warmWriteRows is one row per write class of spec §4 that reaches a document's keys.
var warmWriteRows = []struct {
	name string
	// changes says the write alters at least one read shape of the document.
	changes bool
	ops     func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest
}{
	{"upsert overwrites a document", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opDoc(t, cluster.OpUpsert, id, "Grace")}
	}},
	{"update sets a scalar", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opUpdate(t, id, cluster.UpdateSet, "Age", intValue(9))}
	}},
	{"update unsets a scalar", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opUpdate(t, id, cluster.UpdateUnset, "Age", nil)}
	}},
	{"update incs a scalar", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opUpdate(t, id, cluster.UpdateInc, "Age", intValue(5))}
	}},
	{"update muls a scalar", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opUpdate(t, id, cluster.UpdateMul, "Age", intValue(3))}
	}},
	{"delete", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opDelete(t, id)}
	}},
	{"push to a fifo", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opPush(t, id, "Queue", "q3")}
	}},
	{"push to a lifo", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opPush(t, id, "Stack", "s2")}
	}},
	{"push to a heap", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Heap", cluster.VerbPush, func() ([]byte, error) { return encodeHeapPushArg(7, "h2", u66Item(t, "h2")) })}
	}},
	{"pop", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Stack", cluster.VerbPop, nil)}
	}},
	{"pop of two", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Queue", cluster.VerbPop, func() ([]byte, error) { return encodePopArg(2) })}
	}},
	{"put into a hash", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opPut(t, id, "Table", "k2")}
	}},
	{"put into a btree", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opPut(t, id, "Tree", "k2")}
	}},
	{"take from a hash", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Table", cluster.VerbTake, func() ([]byte, error) { return encodeTakeKeyArg("k1") })}
	}},
	{"take from a heap", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Heap", cluster.VerbTake, func() ([]byte, error) { return encodeTakeEntryArg("h1") })}
	}},
	{"inc of a store element", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opVerb(t, id, "Table", cluster.VerbInc, func() ([]byte, error) {
			return IncArg("counter", u66BSON(t, bson.D{{Key: "n", Value: int32(1)}}), false)
		})}
	}},
	{"claim", false, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opClaim(t, id)}
	}},
	{"ack", false, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opLease(t, cluster.OpAck, id, 0)}
	}},
	{"release", false, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opLease(t, cluster.OpRelease, id, 0)}
	}},
	{"extend", false, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opLease(t, cluster.OpExtend, id, 60_000)}
	}},
	{"several writes in one frame", true, func(t *testing.T, w *readCacheGoldenWorld, id string) []RingKeyedRequest {
		return []RingKeyedRequest{w.opUpdate(t, id, cluster.UpdateInc, "Age", intValue(2)), w.opPush(t, id, "Queue", "q9"), w.opPut(t, id, "Table", "k9")}
	}},
}

// TestWarmGetSeesEveryWriteClass: for each write class that reaches a document's keys, once as
// a lone frame and once inside a RING_BATCH, a document read warm (every read shape, so the
// cache holds it projected and unprojected) is read again after the write and answers what the
// cache-off node answers. Against: a commit the observer does not bracket, a store key that
// changes nothing, a removal moved after the commit.
func TestWarmGetSeesEveryWriteClass(t *testing.T) {
	for _, batched := range []bool{false, true} {
		mode := map[bool]string{false: "single frames", true: "one RING_BATCH"}[batched]
		t.Run(mode, func(t *testing.T) {
			pair := newWarmPair(t)
			for i, row := range warmWriteRows {
				id := fmt.Sprintf("doc-%d", i)
				pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, id) })
				before := pair.requireSameReads(t, row.name+", warm", id)
				pair.requireSameReads(t, row.name+", warm again", id)
				statsBefore := pair.cacheStats()
				pair.each(func(w *readCacheGoldenWorld) { w.send(t, batched, row.ops(t, w, id)...) })
				// A write that changes no byte a read returns (a claim, a release) still has to
				// reach the entry: the observer removed or downgraded it, which only the counters show.
				if statsAfter := pair.cacheStats(); statsAfter.invalidations+statsAfter.downgrades <= statsBefore.invalidations+statsBefore.downgrades {
					t.Fatalf("%s did not remove or downgrade the warm entry of %s: %+v then %+v", row.name, id, statsBefore, statsAfter)
				}
				after := pair.requireSameReads(t, row.name+", after the write", id)
				if row.changes && fmt.Sprint(before) == fmt.Sprint(after) {
					t.Fatalf("%s changed no read shape of %s: the row proves nothing", row.name, id)
				}
			}
			if stats := pair.cacheStats(); stats.hits == 0 || stats.invalidations+stats.downgrades == 0 {
				t.Fatalf("the cached node saw %+v: the rows never exercised a warm entry", stats)
			}
		})
	}
}

// TestWarmGetAfterDeleteIsNotFound: a warm document that is deleted answers not found.
func TestWarmGetAfterDeleteIsNotFound(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "gone") })
	pair.requireSameReads(t, "warm", "gone")
	pair.each(func(w *readCacheGoldenWorld) { w.send(t, false, w.opDelete(t, "gone")) })
	for i, answer := range pair.requireSameReads(t, "after the delete", "gone") {
		if bytes.Contains([]byte(answer), []byte("Ada")) {
			t.Fatalf("read shape %d of a deleted document still answers its body:\n%s", i, answer)
		}
	}
}

// TestWarmGetAfterDropBucketIsRefused: a warm document of a dropped bucket is refused as the
// cache-off node refuses it, and the cache did no work at the drop.
func TestWarmGetAfterDropBucketIsRefused(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "doomed") })
	pair.requireSameReads(t, "warm", "doomed")
	entriesBefore := pair.cacheStats().entries
	pair.each(func(w *readCacheGoldenWorld) {
		if err := w.env.node.DropBucket(context.Background(), u30iDB, warmBucket); err != nil {
			t.Fatalf("dropping the bucket: %v", err)
		}
	})
	got, want := pair.cached.rawRead(t, "doomed"), pair.plain.rawRead(t, "doomed")
	if got != want {
		t.Fatalf("after the drop: cached\n%s\nplain\n%s", got, want)
	}
	if entries := pair.cacheStats().entries; entries > entriesBefore {
		t.Fatalf("the drop left %d entries, more than the %d before it", entries, entriesBefore)
	}
}

// TestRecreatedBucketNeverServesTheOldDocument: a bucket dropped and created again under the
// same name holds none of the old documents, warm or not.
func TestRecreatedBucketNeverServesTheOldDocument(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "old") })
	pair.requireSameReads(t, "warm", "old")
	pair.each(func(w *readCacheGoldenWorld) {
		ctx := context.Background()
		if err := w.env.node.DropBucket(ctx, u30iDB, warmBucket); err != nil {
			t.Fatalf("dropping the bucket: %v", err)
		}
		if _, err := w.env.node.CreateBucket(ctx, u30iDB, warmBucket, warmFields...); err != nil {
			t.Fatalf("creating the bucket again: %v", err)
		}
		ref, err := w.env.node.bucket(ctx, u30iDB, warmBucket)
		if err != nil {
			t.Fatal(err)
		}
		w.env.ref = ref
	})
	got := pair.requireSameReads(t, "after the recreate", "old")
	if bytes.Contains([]byte(got[0]), []byte("Ada")) {
		t.Fatalf("the recreated bucket answered the old document:\n%s", got[0])
	}
}

// TestWarmGetAfterAlterAddsAStoreField: an entry filled under the old table does not hide a
// store field added later: after a push to it, an unprojected read shows it.
func TestWarmGetAfterAlterAddsAStoreField(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "alter") })
	pair.requireSameReads(t, "warm", "alter")
	pair.each(func(w *readCacheGoldenWorld) {
		ctx := context.Background()
		if _, err := w.env.node.AlterBucket(ctx, u30iDB, warmBucket, AlterChange{Add: []FieldEntry{{Name: "Late", Type: "fifoStore"}}}); err != nil {
			t.Fatalf("altering the bucket: %v", err)
		}
		ref, err := w.env.node.bucket(ctx, u30iDB, warmBucket)
		if err != nil {
			t.Fatal(err)
		}
		w.env.ref = ref
		w.send(t, false, w.opPush(t, "alter", "Late", "first"))
	})
	got := pair.requireSameReads(t, "after the alter and the push", "alter")
	if !bytes.Contains([]byte(got[0]), []byte("Late")) {
		t.Fatalf("the unprojected read does not show the added store field:\n%s", got[0])
	}
}

// TestWarmGetOfExpiredDocumentIsNotFound: a document cached while live answers not found once
// its expire time passes, with no write in between: the clock is compared on every hit.
func TestWarmGetOfExpiredDocumentIsNotFound(t *testing.T) {
	fields := []Field{{Name: "Name", Type: "string"}, {Name: "ExpiresAt", Type: "datetime"}}
	cachedWorld := newReadCacheWorld(t, 8, "Session", ExpireSpec{BucketField: "ExpiresAt"}, fields...)
	expiresAt := time.Now().Add(600 * time.Millisecond)
	insert := cachedWorld.opDoc(t, cluster.OpInsert, "s1", "Ada")
	insert.Op.Fields = append(insert.Op.Fields, cluster.FieldOp{FieldID: cachedWorld.env.fieldID(t, "ExpiresAt"), Value: datetimeValue(expiresAt)})
	cachedWorld.send(t, false, insert)
	live := cachedWorld.rawRead(t, "s1")
	if cachedWorld.rawRead(t, "s1") != live || cachedWorld.env.node.docCache.stats().hits == 0 {
		t.Fatalf("the live document was not served from the cache twice:\n%s", live)
	}
	time.Sleep(time.Until(expiresAt) + 200*time.Millisecond)
	after := cachedWorld.rawRead(t, "s1")
	if after == live {
		t.Fatalf("a document past its expire time still answers its body:\n%s", after)
	}
	if projected := cachedWorld.rawRead(t, "s1", "Name"); bytes.Contains([]byte(projected), []byte("Ada")) {
		t.Fatalf("a projected read of an expired document answers its body:\n%s", projected)
	}
}

// TestWarmProjectedThenUnprojected: an entry a projected read filled holds no store states, so
// the unprojected read after it walks (an upgrade) and shows them.
func TestWarmProjectedThenUnprojected(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "pu") })
	if got, want := pair.cached.rawRead(t, "pu", "Name"), pair.plain.rawRead(t, "pu", "Name"); got != want {
		t.Fatalf("projected: cached\n%s\nplain\n%s", got, want)
	}
	missesBefore := pair.cacheStats().misses
	got, want := pair.cached.rawRead(t, "pu"), pair.plain.rawRead(t, "pu")
	if got != want {
		t.Fatalf("unprojected after projected: cached\n%s\nplain\n%s", got, want)
	}
	if pair.cacheStats().misses == missesBefore {
		t.Fatal("the unprojected read was answered by an entry that holds no store states")
	}
	hitsBefore := pair.cacheStats().hits
	pair.cached.rawRead(t, "pu")
	pair.cached.rawRead(t, "pu", "Age")
	if hits := pair.cacheStats().hits; hits != hitsBefore+2 {
		t.Fatalf("%d hits after the upgrade, want %d: the upgraded entry answers both shapes", hits, hitsBefore+2)
	}
}

// TestWarmUnprojectedThenProjected: an entry an unprojected read filled answers a projection.
func TestWarmUnprojectedThenProjected(t *testing.T) {
	pair := newWarmPair(t)
	pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, "up") })
	pair.cached.rawRead(t, "up")
	hitsBefore := pair.cacheStats().hits
	for _, fields := range [][]string{{"Name"}, {"Age"}, {"Age", "Name"}} {
		if got, want := pair.cached.rawRead(t, "up", fields...), pair.plain.rawRead(t, "up", fields...); got != want {
			t.Fatalf("projection %v: cached\n%s\nplain\n%s", fields, got, want)
		}
	}
	if hits := pair.cacheStats().hits; hits != hitsBefore+3 {
		t.Fatalf("%d hits, want %d: a projection missed on an unprojected entry", hits, hitsBefore+3)
	}
}

// getManyOf sends a get-many of ids, projected when fields are named, and returns its reply.
func (w *readCacheGoldenWorld) getManyOf(t *testing.T, fields []string, ids ...string) string {
	t.Helper()
	frame, err := w.handler(context.Background(), transport.NewFrameWithID(transport.OpRingGetMany, u66ID(), getManyGolden("many", fields, ids...).body(t, w)))
	if err != nil {
		t.Fatal(err)
	}
	return replyText(frame)
}

// TestWarmGetManyEqualsLoneGets: a get-many served from a warm cache answers what the cache-off
// node answers, and its keys were served from the cache.
func TestWarmGetManyEqualsLoneGets(t *testing.T) {
	pair := newWarmPair(t)
	ids := []string{"m1", "m2", "m3"}
	for _, id := range ids {
		pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, id) })
		pair.cached.rawRead(t, id)
	}
	hitsBefore := pair.cacheStats().hits
	for _, fields := range [][]string{nil, {"Name", "Age"}} {
		if got, want := pair.cached.getManyOf(t, fields, ids...), pair.plain.getManyOf(t, fields, ids...); got != want {
			t.Fatalf("get-many %v: cached\n%s\nplain\n%s", fields, got, want)
		}
	}
	if hits := pair.cacheStats().hits; hits < hitsBefore+uint64(len(ids)) {
		t.Fatalf("%d hits after two get-many of %d warm keys, want at least %d", hits, len(ids), hitsBefore+uint64(len(ids)))
	}
}

// TestWarmGetManySeesAWriteToOneKey: a write to one key of a warm get-many shows in the next
// get-many, and the other keys still answer from the cache.
func TestWarmGetManySeesAWriteToOneKey(t *testing.T) {
	pair := newWarmPair(t)
	ids := []string{"w1", "w2", "w3"}
	for _, id := range ids {
		pair.each(func(w *readCacheGoldenWorld) { seedWarmDocument(t, w, id) })
	}
	warm := pair.cached.getManyOf(t, nil, ids...)
	if warm != pair.plain.getManyOf(t, nil, ids...) || warm != pair.cached.getManyOf(t, nil, ids...) {
		t.Fatal("the warm get-many differs from the cache-off reply")
	}
	pair.each(func(w *readCacheGoldenWorld) {
		w.send(t, false, w.opUpdate(t, "w2", cluster.UpdateSet, "Age", intValue(77)))
	})
	hitsBefore := pair.cacheStats().hits
	got := pair.cached.getManyOf(t, nil, ids...)
	if want := pair.plain.getManyOf(t, nil, ids...); got != want {
		t.Fatalf("after the write: cached\n%s\nplain\n%s", got, want)
	}
	if got == warm {
		t.Fatal("the get-many did not change after a write to one of its keys")
	}
	if hits := pair.cacheStats().hits; hits < hitsBefore+2 {
		t.Fatalf("%d hits, want at least %d: the untouched keys were not served from the cache", hits, hitsBefore+2)
	}
}

// denyAfter is a ring authorizer that admits until deny is set.
type denyAfter struct{ denied chan struct{} }

func (d denyAfter) Authorize(context.Context, RingAccess) error {
	select {
	case <-d.denied:
		return errors.New("denied for the test")
	default:
		return nil
	}
}

// TestWarmGetStillRefusesADeniedSession: authorization runs above the cache on every read.
func TestWarmGetStillRefusesADeniedSession(t *testing.T) {
	world := newReadCacheWorld(t, 8, warmBucket, ExpireSpec{}, warmFields...)
	seedWarmDocument(t, world, "auth")
	denied := make(chan struct{})
	handler, err := NewRingHandler(world.env.node, u66Next, denyAfter{denied: denied})
	if err != nil {
		t.Fatal(err)
	}
	world.handler = handler
	warm := world.rawRead(t, "auth")
	if world.rawRead(t, "auth") != warm || world.env.node.docCache.stats().hits == 0 {
		t.Fatal("the document was not served warm before the denial")
	}
	close(denied)
	if got := world.rawRead(t, "auth"); got == warm || bytes.Contains([]byte(got), []byte("Ada")) {
		t.Fatalf("a denied session was answered from the cache:\n%s", got)
	}
}

// TestWarmGetStillRefusesAStaleClientEpoch: the client epoch is checked above the cache. The
// epoch sent is ahead of the node's, which is how a client that knows a later table shows.
func TestWarmGetStillRefusesAStaleClientEpoch(t *testing.T) {
	world := newReadCacheWorld(t, 8, warmBucket, ExpireSpec{}, warmFields...)
	seedWarmDocument(t, world, "epoch")
	warm := world.rawRead(t, "epoch")
	if world.rawRead(t, "epoch") != warm {
		t.Fatal("the warm read changed")
	}
	read := world.goldenRead(t, "epoch")
	request := RingKeyedRequest{Read: &read, Prologue: RingPrologue{Epoch: world.env.node.topology.Committed() + 7}}
	payload, err := EncodeRingKeyed(request)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := world.handler(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatal(err)
	}
	if got := replyText(frame); got == warm || bytes.Contains([]byte(got), []byte("Ada")) {
		t.Fatalf("a read at a mismatched client epoch was answered from the cache:\n%s", got)
	}
}

// TestNodeOpenAttachesTheObserverItsReaderUses: the cache a node's reader reads is the one its
// store tells of every commit, and a node with no budget has neither.
func TestNodeOpenAttachesTheObserverItsReaderUses(t *testing.T) {
	off := newReadCacheWorld(t, 0, warmBucket, ExpireSpec{}, warmFields...)
	if off.env.node.docCache != nil || off.env.node.reader.cfg.DocCache != nil {
		t.Fatal("a node with no document cache budget built a cache")
	}
	on := newReadCacheWorld(t, 8, warmBucket, ExpireSpec{}, warmFields...)
	node := on.env.node
	if node.docCache == nil || node.reader.cfg.DocCache != node.docCache {
		t.Fatalf("the node's reader reads %p, the node built %p", node.reader.cfg.DocCache, node.docCache)
	}
	if want := int64(8 << 20); node.docCache.stats().budget != want {
		t.Fatalf("budget %d, want %d", node.docCache.stats().budget, want)
	}
	seedWarmDocument(t, on, "attached")
	on.rawRead(t, "attached")
	before := node.docCache.stats()
	on.send(t, false, on.opUpdate(t, "attached", cluster.UpdateSet, "Age", intValue(2)))
	if after := node.docCache.stats(); after.invalidations == before.invalidations {
		t.Fatalf("a document commit through the node did not reach the reader's cache: before %+v, after %+v", before, after)
	}
}

// TestWarmGetStillRefusesALapsedLease: the lease is checked above the cache, before and after
// every read: a node whose lease lapsed answers nothing, whatever it holds warm.
func TestWarmGetStillRefusesALapsedLease(t *testing.T) {
	world := newU36World(t)
	cache := newDocCache(docCacheTestBudget)
	world.fx.kv.SetCommitObserver(cache)
	world.fx.mustWrite(world.slot, "p1")
	world.reader = NewReader(ReaderConfig{
		Gate: world.gate, KV: world.fx.kv, Holder: world.barrier, PeerReachable: func(uint16, uint64) bool { return true },
		Forward: world.fwd, Self: world.fx.topo.Self(), DocCache: cache,
	})
	for range 2 {
		if _, err := world.get("p1"); err != nil {
			t.Fatalf("a read before the lapse: %v", err)
		}
	}
	if cache.stats().hits == 0 {
		t.Fatal("the document was not served warm before the lapse")
	}
	world.fx.lease.valid.Store(false)
	doc, err := world.get("p1")
	u36Refusal(t, err, cluster.CodeLeaseLapsed)
	if len(doc.Body) != 0 {
		t.Fatalf("a lapsed node answered %x from its cache", doc.Body)
	}
}

// TestReopenedNodeAttachesTheObserverAgain: a node closed and opened on the same directory builds
// a new store, a new cache and a new observer in Node.open; a write after the reopen reaches the
// cache the reader reads. (The store is opened nowhere else: Node.open assigns it once.)
func TestReopenedNodeAttachesTheObserverAgain(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	open := func() *Node {
		node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir, DocumentCacheMB: 8}))
		if err != nil {
			t.Fatalf("opening the node: %v", err)
		}
		return node
	}
	first := open()
	if _, err := first.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateBucket(ctx, u30iDB, "User", Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Insert(ctx, u30iDB, "User", bson.D{{Key: "_id_", Value: "a"}, {Key: "Name", Value: "v1"}}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := open()
	t.Cleanup(func() {
		if err := second.Close(); err != nil {
			t.Errorf("closing the node: %v", err)
		}
	})
	nameOf := func() string {
		doc, err := second.Get(ctx, u30iDB, "User", "a")
		if err != nil {
			t.Fatalf("reading after the reopen: %v", err)
		}
		return bson.Raw(doc.Body).Lookup("Name").StringValue()
	}
	for range 2 { // the second read is the warm one
		if got := nameOf(); got != "v1" {
			t.Fatalf("the reopened node reads %q, want what it wrote before the close, v1", got)
		}
	}
	if _, err := second.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "User", ID: "a", Set: bson.D{{Key: "Name", Value: "v2"}}}); err != nil {
		t.Fatal(err)
	}
	if got := nameOf(); got != "v2" {
		t.Fatalf("a warm read after a write on the reopened node answers %q, want v2", got)
	}
}
