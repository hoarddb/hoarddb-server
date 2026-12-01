package wire

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// manyRig is aggRig (bucket Ledger, whose Fifo, Stack, Ranked, Tree and Table keep sums) plus
// Shelf, a bucket with one store of each type and no aggregates, and Device, whose Log expires its
// elements at "ts". Each holds the document named in manyTarget.
func manyRig(t *testing.T) *Node {
	t.Helper()
	node := aggRig(t)
	manyBuckets(t, node)
	return node
}

func manyBuckets(t *testing.T, node *Node) {
	t.Helper()
	ctx := context.Background()
	shelf := []Field{{Name: "Name", Type: "string"}, {Name: "Items", Type: "fifoStore"}, {Name: "Stack", Type: "lifoStore"},
		{Name: "Pile", Type: "heapStore"}, {Name: "Tags", Type: "hashStore"}, {Name: "Index", Type: "btreeStore"}}
	if _, err := node.CreateBucket(ctx, u30iDB, "Shelf", shelf...); err != nil {
		t.Fatal(err)
	}
	device := []Field{{Name: "Name", Type: "string"}, {Name: "Log", Type: "fifoStore"}}
	if _, err := node.CreateBucketExpiring(ctx, u30iDB, "Device", ExpireSpec{StorePaths: map[string]string{"Log": "ts"}}, device...); err != nil {
		t.Fatal(err)
	}
	for bucket, id := range map[string]string{"Shelf": "s1", "Device": "d1"} {
		if _, err := node.Insert(ctx, u30iDB, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "one"}}); err != nil {
			t.Fatal(err)
		}
	}
}

func shelfTarget(field string) StoreTarget {
	return StoreTarget{Database: u30iDB, Bucket: "Shelf", ID: "s1", Field: field}
}

func deviceTarget() StoreTarget {
	return StoreTarget{Database: u30iDB, Bucket: "Device", ID: "d1", Field: "Log"}
}

// sendMany writes a push many or put many through the owner write path, as the ring server's
// writeVerb does once the edge has passed the arg.
func sendMany(t *testing.T, node *Node, target StoreTarget, verb byte, arg []byte, options ...WriteOption) (WriteAnswer, error) {
	t.Helper()
	ctx := context.Background()
	opts, err := newWriteOptions(options)
	if err != nil {
		t.Fatal(err)
	}
	call, err := node.fieldCall(ctx, target, ringVerbNames[verb])
	if err != nil {
		return WriteAnswer{}, err
	}
	return node.sendVerb(ctx, call, verb, arg, opts)
}

func mustSendMany(t *testing.T, node *Node, target StoreTarget, verb byte, arg []byte, options ...WriteOption) WriteAnswer {
	t.Helper()
	answer, err := sendMany(t, node, target, verb, arg, options...)
	if err != nil {
		t.Fatalf("%s on %s.%s: %v", ringVerbNames[verb], target.Bucket, target.Field, err)
	}
	return answer
}

// docPrefix is the store prefix of field of document id in bucket.
func docPrefix(t *testing.T, node *Node, bucket, id, field string) []byte {
	t.Helper()
	ref, err := node.bucket(context.Background(), u30iDB, bucket)
	if err != nil {
		t.Fatal(err)
	}
	fieldID, err := ref.storeField(field)
	if err != nil {
		t.Fatal(err)
	}
	encID, err := store.EncodeComponent(id)
	if err != nil {
		t.Fatal(err)
	}
	return store.StorePrefix(ref.slot(encID), ref.dbID, ref.entry.Decl.BucketID, encID, fieldID)
}

// fieldKeys is every key of one store field, keyed by what follows the store prefix, so two
// documents' fields compare as stores.
func fieldKeys(t *testing.T, node *Node, bucket, id, field string) map[string]string {
	t.Helper()
	prefix := docPrefix(t, node, bucket, id, field)
	out := map[string]string{}
	for key, value := range storeRange(t, node.kv, prefix) {
		out[key[len(prefix):]] = value
	}
	return out
}

func sameKeys(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if got, ok := b[key]; !ok || got != value {
			return false
		}
	}
	return true
}

func ledgerExpenses(t *testing.T, amounts ...any) [][]byte {
	t.Helper()
	elements := make([][]byte, len(amounts))
	for i, amount := range amounts {
		elements[i] = u63Doc(t, expense(amount, []string{"USD", "EUR", "GBP"}[i%3]))
	}
	return elements
}

func keyedOf(elements [][]byte, keyFormat string) []store.KeyedElement {
	keyed := make([]store.KeyedElement, len(elements))
	for i, element := range elements {
		keyed[i] = store.KeyedElement{Key: fmt.Sprintf(keyFormat, i), Element: element}
	}
	return keyed
}

// requireRefusedBeforeAPosition sends the arg and requires INVALID_ARGUMENT with want as its whole
// text, no log record, no applied position moved and the field's keys as they were.
func requireRefusedBeforeAPosition(t *testing.T, node *Node, target StoreTarget, verb byte, arg []byte, want string, options ...WriteOption) {
	t.Helper()
	before := fieldKeys(t, node, target.Bucket, target.ID, target.Field)
	logged := node.wal.LastSequence()
	applied, err := node.PairPosition(context.Background(), u30iDB, target.Bucket, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sendMany(t, node, target, verb, arg, options...)
	var refused *cluster.Error
	if !errors.As(err, &refused) || refused.Code != cluster.CodeInvalidArgument {
		t.Fatalf("%s = %v, want INVALID_ARGUMENT", ringVerbNames[verb], err)
	}
	if refused.Message != want {
		t.Fatalf("the refusal reads\n  %s\nwant\n  %s", refused.Message, want)
	}
	if node.wal.LastSequence() != logged {
		t.Fatalf("the refused %s took a log position (%d records, was %d)", ringVerbNames[verb], node.wal.LastSequence(), logged)
	}
	if after, _ := node.PairPosition(context.Background(), u30iDB, target.Bucket, target.ID); after != applied {
		t.Fatalf("the pair's applied position moved from %s to %s", applied, after)
	}
	if after := fieldKeys(t, node, target.Bucket, target.ID, target.Field); !sameKeys(before, after) {
		t.Fatalf("the refused %s changed the store: %d keys, then %d", ringVerbNames[verb], len(before), len(after))
	}
}

func shelfOn(field string) string {
	return fmt.Sprintf("field %q of bucket %q in database %q", field, "Shelf", u30iDB)
}

// TestPushManyRefusedAtIndexKWritesNothing: element 7 of 10 fails R2, R3, R4 and R5 in turn. Each
// refusal names index 7 and its reason; nothing is logged, applied or stored, and a retry of the
// fixed list under the same request id applies, so no dedupe entry was recorded either.
func TestPushManyRefusedAtIndexKWritesNothing(t *testing.T) {
	node := manyRig(t)
	future := primitive.DateTime(time.Now().Add(time.Hour).UnixMilli())
	stamped := func(n int) []byte { return u63Doc(t, bson.D{{Key: "n", Value: int32(n)}, {Key: "ts", Value: future}}) }
	nothing := "Nothing was written: no element of this call is stored."

	t.Run("R2 element layout", func(t *testing.T) {
		keyed := keyedOf(manyElements(t, 10), "k%d")
		keyed[7].Key = strings.Repeat("k", 1025)
		arg := u63Doc(t, bson.D{{Key: "kvs", Value: kvsItems(keyed)}})
		requireRefusedBeforeAPosition(t, node, shelfTarget("Tags"), cluster.VerbPutMany, arg,
			"put many on "+shelfOn("Tags")+`: element 7 (kvs[7]): "k" is 1025 bytes and must be 1 to 1024 bytes. `+nothing+" Fix element 7 and send the whole call again.")
	})
	t.Run("R3 repeated key", func(t *testing.T) {
		keyed := keyedOf(manyElements(t, 10), "k%d")
		keyed[7].Key = "k2"
		requireRefusedBeforeAPosition(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(keyed)),
			"put many on "+shelfOn("Tags")+`: elements 2 and 7 both name key "k2". `+nothing+" Give each key once, keeping the value you want, and send the call again.")
		heap := manyHeap(t, 10)
		heap[7].Priority, heap[7].EntryID = heap[2].Priority, heap[2].EntryID
		requireRefusedBeforeAPosition(t, node, shelfTarget("Pile"), cluster.VerbPushMany, mustManyArg(t)(HeapElementsArg(heap)),
			"push many on "+shelfOn("Pile")+fmt.Sprintf(`: elements 2 and 7 both name entry "e2" at priority %d. `, heap[2].Priority)+nothing+" Give each (priority, entry id) once, keeping the element you want, and send the call again.")
	})
	t.Run("R4 element expiry", func(t *testing.T) {
		elements := make([][]byte, 10)
		for i := range elements {
			elements[i] = stamped(i)
		}
		elements[7] = u63Doc(t, bson.D{{Key: "n", Value: int32(7)}})
		requireRefusedBeforeAPosition(t, node, deviceTarget(), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)),
			fmt.Sprintf(`push many on field "Log" of bucket "Device" in database %q: element 7 (vs[7]): %s. `, u30iDB,
				strings.TrimSuffix(pushExpiryRefusal(u30iDB, "Device", "Log", "ts", elements[7]), "."))+nothing)
	})
	t.Run("R5 aggregate", func(t *testing.T) {
		elements := ledgerExpenses(t, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
		elements[7] = u63Doc(t, bson.D{{Key: "Currency", Value: "USD"}})
		refusal := aggDryRefusal(t, node, "Fifo", elements[7])
		requireRefusedBeforeAPosition(t, node, aggTarget("Fifo"), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)),
			fmt.Sprintf(`push many on field "Fifo" of bucket "Ledger" in database %q: element 7 (vs[7]): %s`, u30iDB, refusal))
	})

	// The same request id with the list fixed applies: the refusals recorded no dedupe entry.
	requestID := WithRequestID([16]byte{0x47, 7})
	keyed := keyedOf(manyElements(t, 10), "k%d")
	keyed[7].Key = "k2"
	if _, err := sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(keyed)), requestID); err == nil {
		t.Fatal("the repeated key was taken")
	}
	keyed[7].Key = "k7"
	if answer := mustSendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(keyed)), requestID); answer.Deduped {
		t.Fatal("the fixed list under the refused request id was answered deduped: the refusal recorded a dedupe entry")
	}
	if got, err := node.CountField(context.Background(), shelfTarget("Tags")); err != nil || got != 10 {
		t.Fatalf("the store counts %d, %v; want 10", got, err)
	}
}

func kvsItems(keyed []store.KeyedElement) bson.A {
	var items bson.A
	for _, element := range keyed {
		items = append(items, bson.D{{Key: "k", Value: element.Key}, {Key: "v", Value: element.Element}})
	}
	return items
}

// aggDryRefusal is the W-A1 or W-A2 text a single push of element into field of l1 is refused with.
func aggDryRefusal(t *testing.T, node *Node, field string, element []byte) string {
	t.Helper()
	arg, err := encodeElementArg(element)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sendMany(t, node, aggTarget(field), cluster.VerbPush, arg)
	var refused *cluster.Error
	if !errors.As(err, &refused) {
		t.Fatalf("a single push of %x = %v, want an aggregate refusal", element, err)
	}
	_, text, found := strings.Cut(refused.Message, ": ")
	if !found || !strings.HasPrefix(text, "AGGREGATE_") {
		t.Fatalf("a single push of %x is refused with %q, want an AGGREGATE_ text after the document", element, refused.Message)
	}
	return text
}

// TestManyRefusalNamesTheLowestFailingIndex: elements 3 and 7 both bad names 3, whatever kind of
// check each fails.
func TestManyRefusalNamesTheLowestFailingIndex(t *testing.T) {
	node := manyRig(t)
	keyed := keyedOf(manyElements(t, 10), "k%d")
	keyed[3].Element, keyed[7].Element = nil, nil
	arg := u63Doc(t, bson.D{{Key: "kvs", Value: kvsItems(keyed)}})
	_, err := sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, arg)
	if err == nil || !strings.Contains(err.Error(), "element 3 (kvs[3])") {
		t.Fatalf("two empty elements refused with %v, want element 3 named", err)
	}
	// A repeat at 3 comes before an empty element at 5.
	keyed = keyedOf(manyElements(t, 10), "k%d")
	keyed[3].Key, keyed[5].Element = "k0", nil
	arg = u63Doc(t, bson.D{{Key: "kvs", Value: kvsItems(keyed)}})
	_, err = sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, arg)
	if err == nil || !strings.Contains(err.Error(), "elements 0 and 3 both name key") {
		t.Fatalf("a repeat at 3 and an empty element at 5 refused with %v, want the repeat at 3", err)
	}
	// An empty element at 2 comes before a repeat at 6.
	keyed = keyedOf(manyElements(t, 10), "k%d")
	keyed[2].Element, keyed[6].Key = nil, "k0"
	arg = u63Doc(t, bson.D{{Key: "kvs", Value: kvsItems(keyed)}})
	_, err = sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, arg)
	if err == nil || !strings.Contains(err.Error(), "element 2 (kvs[2])") {
		t.Fatalf("an empty element at 2 and a repeat at 6 refused with %v, want element 2", err)
	}
}

// TestManyAggregateDryRunFollowsApplyOrder: the dry run applies each element's removal then its
// add, in index order, as the apply does. A list that passes only with every removal first is
// refused before a position (the apply would fail after the append and fence the pair), and one
// that passes in apply order is applied, though adding every element first would overflow.
func TestManyAggregateDryRunFollowsApplyOrder(t *testing.T) {
	node := manyRig(t)
	ctx := context.Background()
	big := int64(math.MaxInt64 / 4) // 2^61 - 1: two of them fit the 2^62 bound
	if err := node.Put(ctx, PutRequest{StoreTarget: aggTarget("Table"), Key: "old", Element: expense(big, "USD")}); err != nil {
		t.Fatal(err)
	}
	if err := node.Put(ctx, PutRequest{StoreTarget: aggTarget("Table"), Key: "other", Element: expense(big, "USD")}); err != nil {
		t.Fatal(err)
	}
	// Apply order: element 0 adds 10 over 2^62 - 2, past the bound, before element 1 removes "old".
	refused := []store.KeyedElement{{Key: "new", Element: u63Doc(t, expense(int64(10), "USD"))}, {Key: "old", Element: u63Doc(t, expense(int64(1), "USD"))}}
	_, err := sendMany(t, node, aggTarget("Table"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(refused)))
	if err == nil || !strings.Contains(err.Error(), "element 0 (kvs[0])") || !strings.Contains(err.Error(), "AGGREGATE_RANGE") {
		t.Fatalf("a put many whose first element overflows before the second removes = %v, want AGGREGATE_RANGE at element 0", err)
	}
	// Apply order: element 0 replaces "old" (removes 2^61 - 1, adds 10), then element 1 adds 2^61 - 20.
	// Adding both first would reach 3 * 2^61 and overflow.
	applied := []store.KeyedElement{{Key: "old", Element: u63Doc(t, expense(int64(10), "USD"))}, {Key: "new", Element: u63Doc(t, expense(big-20, "USD"))}}
	mustSendMany(t, node, aggTarget("Table"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(applied)))
	sum, found := aggRead(t, node, "Table", 1, nil)
	if !found {
		t.Fatal("the Table sum is missing")
	}
	total, _, err := store.DecodeSumValue(nil, sum)
	if err != nil || total.Whole != big+10+big-20 {
		t.Fatalf("the Table sum is %+v, %v; want %d", total, err, big+10+big-20)
	}
}

// TestPutManyAppliesAllWithAggregatesAndCount: a put many over a store with aggregates leaves the
// keys, the count and every aggregate key exactly as the same puts one by one leave another
// document's store.
func TestPutManyAppliesAllWithAggregatesAndCount(t *testing.T) {
	node := manyRig(t)
	ctx := context.Background()
	if _, err := node.Insert(ctx, u30iDB, "Ledger", bson.D{{Key: "_id_", Value: "l2"}, {Key: "Name", Value: "two"}}); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"Tree", "Table"} {
		base := keyedOf(ledgerExpenses(t, 5, 6, 7), "k%d")
		list := keyedOf(ledgerExpenses(t, int64(1), int32(2), 3.5, int64(-4), int64(5), int64(6)), "k%d")
		mustSendMany(t, node, aggTarget(field), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(base)))
		mustSendMany(t, node, aggTarget(field), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(list)))
		single := StoreTarget{Database: u30iDB, Bucket: "Ledger", ID: "l2", Field: field}
		for _, element := range append(base, list...) {
			if err := node.Put(ctx, PutRequest{StoreTarget: single, Key: element.Key, Element: rawDoc(t, element.Element)}); err != nil {
				t.Fatal(err)
			}
		}
		many, one := fieldKeys(t, node, "Ledger", "l1", field), fieldKeys(t, node, "Ledger", "l2", field)
		if !sameKeys(many, one) {
			t.Fatalf("%s: the put many left %d keys and the single puts %d, or their bytes differ", field, len(many), len(one))
		}
		if got, err := node.CountField(ctx, aggTarget(field)); err != nil || got != 6 {
			t.Fatalf("%s counts %d, %v; want 6", field, got, err)
		}
	}
}

func rawDoc(t *testing.T, raw []byte) bson.D {
	t.Helper()
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

// TestPushManyMatchesSinglePushesOnEveryQueue: a push many to a fifoStore, lifoStore and heapStore
// with aggregates leaves the store a run of single pushes leaves.
func TestPushManyMatchesSinglePushesOnEveryQueue(t *testing.T) {
	node := manyRig(t)
	ctx := context.Background()
	if _, err := node.Insert(ctx, u30iDB, "Ledger", bson.D{{Key: "_id_", Value: "l2"}, {Key: "Name", Value: "two"}}); err != nil {
		t.Fatal(err)
	}
	elements := ledgerExpenses(t, int64(1), int64(2), int64(3), int64(4))
	for _, field := range []string{"Fifo", "Stack"} {
		mustSendMany(t, node, aggTarget(field), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
		for _, element := range elements {
			if err := node.Push(ctx, PushRequest{StoreTarget: StoreTarget{Database: u30iDB, Bucket: "Ledger", ID: "l2", Field: field}, Element: rawDoc(t, element)}); err != nil {
				t.Fatal(err)
			}
		}
		if many, one := fieldKeys(t, node, "Ledger", "l1", field), fieldKeys(t, node, "Ledger", "l2", field); !sameKeys(many, one) {
			t.Fatalf("%s: the push many and the single pushes left different stores (%d and %d keys)", field, len(many), len(one))
		}
	}
	heap := []store.HeapElement{{Priority: 3, EntryID: "a", Element: elements[0]}, {Priority: 1, EntryID: "b", Element: elements[1]}, {Priority: 3, EntryID: "c", Element: elements[2]}}
	mustSendMany(t, node, aggTarget("Ranked"), cluster.VerbPushMany, mustManyArg(t)(HeapElementsArg(heap)))
	for _, entry := range heap {
		if err := node.Push(ctx, PushRequest{StoreTarget: StoreTarget{Database: u30iDB, Bucket: "Ledger", ID: "l2", Field: "Ranked"}, Element: rawDoc(t, entry.Element), Priority: entry.Priority, EntryID: entry.EntryID}); err != nil {
			t.Fatal(err)
		}
	}
	if many, one := fieldKeys(t, node, "Ledger", "l1", "Ranked"), fieldKeys(t, node, "Ledger", "l2", "Ranked"); !sameKeys(many, one) {
		t.Fatalf("Ranked: the push many and the single pushes left different stores (%d and %d keys)", len(many), len(one))
	}
}

// TestPushManyOnExpiringFieldWritesAnEntryPerElement: each element of a push many to an expiring
// fifoStore gets its expiry entry, at its own position, as single pushes give.
func TestPushManyOnExpiringFieldWritesAnEntryPerElement(t *testing.T) {
	node := manyRig(t)
	at := time.Now().Add(time.Hour).UnixMilli()
	elements := make([][]byte, 5)
	for i := range elements {
		elements[i] = u63Doc(t, bson.D{{Key: "n", Value: int32(i)}, {Key: "ts", Value: primitive.DateTime(at + int64(i))}})
	}
	before := expiryEntryCount(t, node)
	mustSendMany(t, node, deviceTarget(), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
	if got := expiryEntryCount(t, node) - before; got != 5 {
		t.Fatalf("a push many of 5 expiring elements wrote %d expiry entries, want 5", got)
	}
	if got, err := node.CountField(context.Background(), deviceTarget()); err != nil || got != 5 {
		t.Fatalf("the Log counts %d, %v; want 5", got, err)
	}
}

// expiryEntryCount is the number of expiry queue entries in the node's store.
func expiryEntryCount(t *testing.T, node *Node) int {
	t.Helper()
	return len(storeRange(t, node.kv, storage.ExpiryPrefix()))
}

// TestManyBatchNeedRefusesAndNamesTheFit: an operation whose batch would not fit the cluster-wide
// bound is refused before a position with R6, naming the largest leading count that fits; that
// many are applied and one more is refused.
func TestManyBatchNeedRefusesAndNamesTheFit(t *testing.T) {
	node := u30iOpen(t, t.TempDir())
	id, elements := wideByRig(t, node, 8, 700)
	target := StoreTarget{Database: u30iDB, Bucket: "Wide", ID: id, Field: "Log"}
	_, err := sendMany(t, node, target, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
	var refused *cluster.Error
	if !errors.As(err, &refused) || refused.Code != cluster.CodeInvalidArgument || !strings.Contains(refused.Message, "so that every copy can apply it. Nothing was written. Send at most ") {
		t.Fatalf("a push many of %d elements with 8 by-aggregates each = %v, want R6", len(elements), err)
	}
	if !strings.Contains(refused.Message, fmt.Sprintf("one write holds at most %d bytes", manyBatchRoom)) {
		t.Fatalf("R6 does not name the cluster-wide room %d: %s", manyBatchRoom, refused.Message)
	}
	var fit int
	if _, err := fmt.Sscanf(refused.Message[strings.LastIndex(refused.Message, "Send at most ")+len("Send at most "):], "%d", &fit); err != nil || fit < 1 || fit >= len(elements) {
		t.Fatalf("R6 names a fit of %d (%v): %s", fit, err, refused.Message)
	}
	if _, err := sendMany(t, node, target, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements[:fit+1]))); err == nil {
		t.Fatalf("%d elements, one more than the named fit, were applied", fit+1)
	}
	mustSendMany(t, node, target, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements[:fit])))
}

// wideByRig declares bucket Wide on node, whose fifoStore Log keeps a count by over each of the
// paths b0 … b(paths-1), and inserts one document under a 900-byte id. Each of the n elements it
// returns has its own value at every path, so each adds paths aggregate keys of about a kilobyte:
// the batch, not the arg, is what such a list runs out of.
func wideByRig(t *testing.T, node *Node, paths, n int) (string, [][]byte) {
	t.Helper()
	ctx := context.Background()
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil && !strings.Contains(err.Error(), "exists") {
		t.Fatal(err)
	}
	var decls []AggregateDecl
	for p := range paths {
		decls = append(decls, AggregateDecl{Store: "Log", Kind: "count by", By: fmt.Sprintf("b%d", p)})
	}
	if _, err := node.CreateBucketWithAggregates(ctx, u30iDB, "Wide", []Field{{Name: "Name", Type: "string"}, {Name: "Log", Type: "fifoStore"}}, decls); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("w", 900)
	if _, err := node.Insert(ctx, u30iDB, "Wide", bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "wide"}}); err != nil {
		t.Fatal(err)
	}
	elements := make([][]byte, n)
	for i := range elements {
		var doc bson.D
		for p := range paths {
			doc = append(doc, bson.E{Key: fmt.Sprintf("b%d", p), Value: fmt.Sprintf("%04d%d", i, p)})
		}
		elements[i] = u63Doc(t, doc)
	}
	return id, elements
}

// TestManyBatchBoundIgnoresTheOwnersMemtable: an owner with a 256 MiB memtable, whose own batch
// bound is about 40 MB, still refuses an operation over the cluster-wide room: a copy with the
// smallest memtable could never commit it.
func TestManyBatchBoundIgnoresTheOwnersMemtable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), MemTableMB: 256}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if node.kv.MaxBatchBytes() < 4*manyBatchRoom {
		t.Fatalf("the owner's own batch bound is %d, want one far above the cluster-wide %d", node.kv.MaxBatchBytes(), manyBatchRoom)
	}
	id, elements := wideByRig(t, node, 8, 700)
	_, err = sendMany(t, node, StoreTarget{Database: u30iDB, Bucket: "Wide", ID: id, Field: "Log"}, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
	if err == nil || !strings.Contains(err.Error(), "so that every copy can apply it") {
		t.Fatalf("an operation over the cluster-wide room on a large-memtable owner = %v, want R6", err)
	}
}

// TestManyBatchNeedCountsDistinctAggregateKeys: 1,000 puts that replace, on a store with three
// sums, touch three aggregate keys. The single verbs' worst case (every spec times every add and
// remove, each at the by cap) charges 6,000 keys, about 6.6 MB, and would refuse it.
func TestManyBatchNeedCountsDistinctAggregateKeys(t *testing.T) {
	node := u30iOpen(t, t.TempDir())
	ctx := context.Background()
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	decls := []AggregateDecl{{Store: "Book", Kind: "sum", Field: "a"}, {Store: "Book", Kind: "sum", Field: "b"}, {Store: "Book", Kind: "sum", Field: "c"}}
	if _, err := node.CreateBucketWithAggregates(ctx, u30iDB, "Sums", []Field{{Name: "Name", Type: "string"}, {Name: "Book", Type: "hashStore"}}, decls); err != nil {
		t.Fatal(err)
	}
	if _, err := node.Insert(ctx, u30iDB, "Sums", bson.D{{Key: "_id_", Value: "s"}, {Key: "Name", Value: "s"}}); err != nil {
		t.Fatal(err)
	}
	list := func(round int) []byte {
		keyed := make([]store.KeyedElement, 1000)
		for i := range keyed {
			keyed[i] = store.KeyedElement{Key: fmt.Sprintf("k%04d", i), Element: u63Doc(t, bson.D{{Key: "a", Value: int32(round)}, {Key: "b", Value: int32(i)}, {Key: "c", Value: int32(1)}})}
		}
		return mustManyArg(t)(KeyedElementsArg(keyed))
	}
	target := StoreTarget{Database: u30iDB, Bucket: "Sums", ID: "s", Field: "Book"}
	mustSendMany(t, node, target, cluster.VerbPutMany, list(1))
	mustSendMany(t, node, target, cluster.VerbPutMany, list(2))
	if got, err := node.CountField(ctx, target); err != nil || got != 1000 {
		t.Fatalf("Book counts %d, %v; want 1000", got, err)
	}
}

// TestManyBatchNeedChargesActualAggregateKeyLengths: 1,000 elements with six short by values each
// touch 6,000 aggregate keys of a few dozen bytes. Charged at the 1,024-byte by cap they would be
// about 6.6 MB, over the room; at their actual lengths they fit, and the operation is admitted.
func TestManyBatchNeedChargesActualAggregateKeyLengths(t *testing.T) {
	node := u30iOpen(t, t.TempDir())
	ctx := context.Background()
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	var decls []AggregateDecl
	for p := range 6 {
		decls = append(decls, AggregateDecl{Store: "Log", Kind: "count by", By: fmt.Sprintf("b%d", p)})
	}
	if _, err := node.CreateBucketWithAggregates(ctx, u30iDB, "Short", []Field{{Name: "Name", Type: "string"}, {Name: "Log", Type: "fifoStore"}}, decls); err != nil {
		t.Fatal(err)
	}
	if _, err := node.Insert(ctx, u30iDB, "Short", bson.D{{Key: "_id_", Value: "s"}, {Key: "Name", Value: "s"}}); err != nil {
		t.Fatal(err)
	}
	elements := make([][]byte, 1000)
	for i := range elements {
		var doc bson.D
		for p := range 6 {
			doc = append(doc, bson.E{Key: fmt.Sprintf("b%d", p), Value: int32(i*10 + p)})
		}
		elements[i] = u63Doc(t, doc)
	}
	target := StoreTarget{Database: u30iDB, Bucket: "Short", ID: "s", Field: "Log"}
	mustSendMany(t, node, target, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
	if got, err := node.CountField(ctx, target); err != nil || got != 1000 {
		t.Fatalf("Log counts %d, %v; want 1000", got, err)
	}
}

// TestManyVerbOnWrongStoreTypeNamesTheVerbThatFits: at the edge a push many to a hashStore is
// refused with the field's type and the verbs it takes; at the owner (a record that bypassed the
// edge) with R7, explainVerb's text with the many rows.
func TestManyVerbOnWrongStoreTypeNamesTheVerbThatFits(t *testing.T) {
	node := manyRig(t)
	ctx := context.Background()
	call, err := node.fieldCall(ctx, shelfTarget("Tags"), "push many")
	if err == nil {
		t.Fatalf("push many on a hashStore resolved to %+v", call)
	}
	for _, want := range []string{"push many on app.Shelf.Tags: the field is a hashStore", "push many takes a fifoStore, lifoStore or heapStore", "put many"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the edge refusal %q does not contain %q", err.Error(), want)
		}
	}
	// At the owner: resolve the field as put many would, then send verb 6 to it.
	call, err = node.fieldCall(ctx, shelfTarget("Tags"), "put many")
	if err != nil {
		t.Fatal(err)
	}
	opts, _ := newWriteOptions(nil)
	_, err = node.sendVerb(ctx, call, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(manyElements(t, 2))), opts)
	if err == nil || !strings.Contains(err.Error(), "push many cannot be applied to "+shelfOn("Tags")+", which is a hashStore") ||
		!strings.Contains(err.Error(), pushManyTakes) {
		t.Fatalf("verb 6 on a hashStore at the owner = %v, want R7", err)
	}
	call, err = node.fieldCall(ctx, shelfTarget("Items"), "push many")
	if err != nil {
		t.Fatal(err)
	}
	_, err = node.sendVerb(ctx, call, cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 2))), opts)
	if err == nil || !strings.Contains(err.Error(), "put many cannot be applied to "+shelfOn("Items")+", which is a fifoStore") || !strings.Contains(err.Error(), putManyTakes) {
		t.Fatalf("verb 7 on a fifoStore at the owner = %v, want R7", err)
	}
	// {es} sent to a fifoStore: the verb fits, the layout does not.
	_, err = node.sendVerb(ctx, call, cluster.VerbPushMany, mustManyArg(t)(HeapElementsArg(manyHeap(t, 2))), opts)
	if err == nil || !strings.Contains(err.Error(), `its one member must be "vs"`) {
		t.Fatalf("{es} on a fifoStore = %v, want the layout refusal", err)
	}
}

// TestManyVerbTablesHaveEveryVerb: every verb 1 to 7 has a row in each table keyed by verb, so no
// verb is named "" in a refusal or matched against no store types (GAP-47 §16 item 4).
func TestManyVerbTablesHaveEveryVerb(t *testing.T) {
	for verb := cluster.VerbPush; verb <= cluster.VerbPutMany; verb++ {
		name, ok := ringVerbNames[verb]
		if !ok || name == "" {
			t.Errorf("ringVerbNames has no row for verb %d", verb)
			continue
		}
		if row, ok := verbTakes[verb]; !ok || row.name != name || row.takes == "" {
			t.Errorf("verbTakes row for verb %d is %+v, want the name %q", verb, row, name)
		}
		if verbStoreTypes[name] == "" {
			t.Errorf("verbStoreTypes has no row for %q", name)
		}
		fits := 0
		for _, engine := range []store.FieldEngine{store.FieldHash, store.FieldBTree, store.FieldFIFO, store.FieldLIFO, store.FieldHeap, store.FieldBlob} {
			_, shaped := verbShapeOf(verb, engine)
			if shaped != takesVerb(engine, name) {
				t.Errorf("verb %d on %v: verbShapeOf says %v and takesVerb %v", verb, engine, shaped, !shaped)
			}
			if shaped {
				fits++
				if !strings.Contains(engineVerbs[engine], name) {
					t.Errorf("engineVerbs of %v does not list %q", engine, name)
				}
			}
		}
		if fits == 0 {
			t.Errorf("verb %d fits no store type", verb)
		}
	}
}

// TestManyOpsAreCountedNodeWide: an applied push many and put many are counted once each with
// their elements; a deduped retry and a refusal are not (GAP-47 §11).
func TestManyOpsAreCountedNodeWide(t *testing.T) {
	type observed struct {
		verb     byte
		elements int
	}
	var seen []observed
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), StoreManyObserved: func(verb byte, elements int) {
		seen = append(seen, observed{verb, elements})
	}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	manyBuckets(t, node)
	retry := WithRequestID([16]byte{0x47, 11})
	mustSendMany(t, node, shelfTarget("Items"), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(manyElements(t, 3))))
	mustSendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 5))), retry)
	if answer := mustSendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 5))), retry); !answer.Deduped {
		t.Fatal("the retry was not deduped")
	}
	repeated := manyKeyed(t, 2)
	repeated[1].Key = repeated[0].Key
	if _, err := sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(repeated))); err == nil {
		t.Fatal("a repeated key was taken")
	}
	if fmt.Sprint(seen) != fmt.Sprint([]observed{{cluster.VerbPushMany, 3}, {cluster.VerbPutMany, 5}}) {
		t.Fatalf("observed %v, want push many of 3 then put many of 5", seen)
	}
}

// TestManyBatchRoomIsTheSmallestMemtablesBound pins manyBatchRoom to the bound every member can
// commit, whatever this node's memtable: config.MemtableBatchBytes(config.MinMemtableMB) less the
// reserve an insert leaves for the dedupe entry and the pair record.
func TestManyBatchRoomIsTheSmallestMemtablesBound(t *testing.T) {
	if want := config.MemtableBatchBytes(config.MinMemtableMB) - insertBatchReserve; manyBatchRoom != want || want != 5_029_068 {
		t.Fatalf("manyBatchRoom is %d, want %d (5,029,068)", manyBatchRoom, want)
	}
}
