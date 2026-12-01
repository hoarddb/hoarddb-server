package wire

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// manyElements is n distinct small elements, element i holding {n: i}.
func manyElements(t testing.TB, n int) [][]byte {
	t.Helper()
	elements := make([][]byte, n)
	for i := range elements {
		elements[i] = u63Doc(t, bson.D{{Key: "n", Value: int32(i)}})
	}
	return elements
}

func manyHeap(t testing.TB, n int) []store.HeapElement {
	t.Helper()
	entries := make([]store.HeapElement, n)
	for i, element := range manyElements(t, n) {
		entries[i] = store.HeapElement{Priority: int64(i%7) - 3, EntryID: fmt.Sprintf("e%d", i), Element: element}
	}
	return entries
}

func manyKeyed(t testing.TB, n int) []store.KeyedElement {
	t.Helper()
	keyed := make([]store.KeyedElement, n)
	for i, element := range manyElements(t, n) {
		keyed[i] = store.KeyedElement{Key: fmt.Sprintf("k%04d", i), Element: element}
	}
	return keyed
}

// mustManyArg returns the arg an encoder made, failing t on its error.
func mustManyArg(t testing.TB) func(arg []byte, err error) []byte {
	return func(arg []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encoding a many-element arg: %v", err)
		}
		return arg
	}
}

// TestManyShapesFollowTheSpecTable: verb 6 is {vs} on a fifoStore or lifoStore and {es} on a
// heapStore, verb 7 is {kvs} on a hashStore or btreeStore, and nothing else (GAP-47 §2.1).
func TestManyShapesFollowTheSpecTable(t *testing.T) {
	want := map[byte]map[store.FieldEngine]verbShape{
		cluster.VerbPushMany: {store.FieldFIFO: shapeElements, store.FieldLIFO: shapeElements, store.FieldHeap: shapeHeapElements},
		cluster.VerbPutMany:  {store.FieldHash: shapeKeyedElements, store.FieldBTree: shapeKeyedElements},
	}
	for verb, engines := range want {
		for _, engine := range []store.FieldEngine{store.FieldHash, store.FieldBTree, store.FieldFIFO, store.FieldLIFO, store.FieldHeap, store.FieldBlob} {
			shape, ok := verbShapeOf(verb, engine)
			wantShape, fits := engines[engine]
			if ok != fits || shape != wantShape {
				t.Errorf("verb %d on %v = %v, %v; want %v, %v", verb, engine, shape, ok, wantShape, fits)
			}
		}
	}
}

// TestManyArgsRoundTrip: each shape encodes to the spec's BSON, with every item byte for byte the
// single verb's arg, and decodes back to the same list in order.
func TestManyArgsRoundTrip(t *testing.T) {
	elements := manyElements(t, 3)
	vs := mustManyArg(t)(ElementsArg(elements))
	if want := u63Doc(t, bson.D{{Key: "vs", Value: bson.A{elements[0], elements[1], elements[2]}}}); !bytes.Equal(vs, want) {
		t.Fatalf("ElementsArg = %x, want %x", vs, want)
	}
	got, err := decodeManyArg(shapeElements, vs)
	if err != nil || len(got.Elements) != 3 {
		t.Fatalf("decode {vs} = %+v, %v", got, err)
	}
	for i := range elements {
		if !bytes.Equal(got.Elements[i], elements[i]) {
			t.Errorf("vs[%d] = %x, want %x", i, got.Elements[i], elements[i])
		}
	}

	heap := manyHeap(t, 3)
	es := mustManyArg(t)(HeapElementsArg(heap))
	var items bson.A
	for _, entry := range heap {
		single, err := encodeHeapPushArg(entry.Priority, entry.EntryID, entry.Element)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, bson.Raw(single))
	}
	if want := u63Doc(t, bson.D{{Key: "es", Value: items}}); !bytes.Equal(es, want) {
		t.Fatalf("HeapElementsArg = %x, want each item to be the single heap push arg %x", es, want)
	}
	gotHeap, err := decodeManyArg(shapeHeapElements, es)
	if err != nil || len(gotHeap.Heap) != 3 {
		t.Fatalf("decode {es} = %+v, %v", gotHeap, err)
	}
	for i := range heap {
		if gotHeap.Heap[i].Priority != heap[i].Priority || gotHeap.Heap[i].EntryID != heap[i].EntryID || !bytes.Equal(gotHeap.Heap[i].Element, heap[i].Element) {
			t.Errorf("es[%d] = %+v, want %+v", i, gotHeap.Heap[i], heap[i])
		}
	}

	keyed := manyKeyed(t, 3)
	kvs := mustManyArg(t)(KeyedElementsArg(keyed))
	items = nil
	for _, element := range keyed {
		single, err := encodePutArg(element.Key, element.Element)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, bson.Raw(single))
	}
	if want := u63Doc(t, bson.D{{Key: "kvs", Value: items}}); !bytes.Equal(kvs, want) {
		t.Fatalf("KeyedElementsArg = %x, want each item to be the single put arg %x", kvs, want)
	}
	gotKeyed, err := decodeManyArg(shapeKeyedElements, kvs)
	if err != nil || len(gotKeyed.Keyed) != 3 {
		t.Fatalf("decode {kvs} = %+v, %v", gotKeyed, err)
	}
	for i := range keyed {
		if gotKeyed.Keyed[i].Key != keyed[i].Key || !bytes.Equal(gotKeyed.Keyed[i].Element, keyed[i].Element) {
			t.Errorf("kvs[%d] = %+v, want %+v", i, gotKeyed.Keyed[i], keyed[i])
		}
	}
	// A shape is not read as another: {vs} is not {kvs}.
	if _, err := decodeManyArg(shapeKeyedElements, vs); err == nil {
		t.Error("a {vs} arg decoded as {kvs}")
	}
}

// TestManyArgSizeMatchesTheFormula holds the §2.1 size formulas to the encoders' bytes over random
// lists, so a loader can cut a list without encoding it.
func TestManyArgSizeMatchesTheFormula(t *testing.T) {
	rng := rand.New(rand.NewSource(47))
	for round := 0; round < 200; round++ {
		n := 1 + rng.Intn(1000)
		elements := make([][]byte, n)
		heap := make([]store.HeapElement, n)
		keyed := make([]store.KeyedElement, n)
		for i := range elements {
			elements[i] = bytes.Repeat([]byte{byte(i)}, 1+rng.Intn(40))
			entryID := strings.Repeat("e", 1+rng.Intn(30)) + fmt.Sprint(i)
			heap[i] = store.HeapElement{Priority: rng.Int63() - rng.Int63(), EntryID: entryID, Element: elements[i]}
			keyed[i] = store.KeyedElement{Key: entryID, Element: elements[i]}
		}
		if arg := mustManyArg(t)(ElementsArg(elements)); len(arg) != elementsArgSize(elements) {
			t.Fatalf("{vs} of %d: %d bytes, formula %d", n, len(arg), elementsArgSize(elements))
		}
		if arg := mustManyArg(t)(HeapElementsArg(heap)); len(arg) != heapElementsArgSize(heap) {
			t.Fatalf("{es} of %d: %d bytes, formula %d", n, len(arg), heapElementsArgSize(heap))
		}
		if arg := mustManyArg(t)(KeyedElementsArg(keyed)); len(arg) != keyedElementsArgSize(keyed) {
			t.Fatalf("{kvs} of %d: %d bytes, formula %d", n, len(arg), keyedElementsArgSize(keyed))
		}
	}
}

// manyOracleAccepts is the rule the walker is held to: unmarshal into the matching Go document,
// marshal again, and the bytes are the same (decodeVerbDoc, the single verbs' decoder).
func manyOracleAccepts(shape verbShape, arg []byte) (manyArg, bool) {
	switch shape {
	case shapeElements:
		var doc elementsArgDoc
		if decodeVerbDoc(arg, &doc) != nil {
			return manyArg{}, false
		}
		return manyArg{Elements: doc.Vs}, true
	case shapeHeapElements:
		var doc heapElementsArgDoc
		if decodeVerbDoc(arg, &doc) != nil {
			return manyArg{}, false
		}
		heap := make([]store.HeapElement, len(doc.Es))
		for i, item := range doc.Es {
			heap[i] = store.HeapElement{Priority: item.P, EntryID: item.E, Element: item.V}
		}
		return manyArg{Heap: heap}, true
	default:
		var doc keyedElementsArgDoc
		if decodeVerbDoc(arg, &doc) != nil {
			return manyArg{}, false
		}
		keyed := make([]store.KeyedElement, len(doc.Kvs))
		for i, item := range doc.Kvs {
			keyed[i] = store.KeyedElement{Key: item.K, Element: item.V}
		}
		return manyArg{Keyed: keyed}, true
	}
}

// manyWalked is what the walker reads from arg, with no count or element check.
func manyWalked(shape verbShape, arg []byte) (manyArg, error) {
	var walked manyArg
	_, walkErr := walkManyArg(shape, arg, func(_ int, item manyItem) {
		switch shape {
		case shapeElements:
			walked.Elements = append(walked.Elements, item.element)
		case shapeHeapElements:
			walked.Heap = append(walked.Heap, store.HeapElement{Priority: item.priority, EntryID: string(item.key), Element: item.element})
		default:
			walked.Keyed = append(walked.Keyed, store.KeyedElement{Key: string(item.key), Element: item.element})
		}
	})
	if walkErr != nil {
		return manyArg{}, walkErr
	}
	return walked, nil
}

func sameManyItems(a, b manyArg) bool {
	if a.count() != b.count() {
		return false
	}
	for i := range a.Elements {
		if !bytes.Equal(a.Elements[i], b.Elements[i]) {
			return false
		}
	}
	for i := range a.Heap {
		if a.Heap[i].Priority != b.Heap[i].Priority || a.Heap[i].EntryID != b.Heap[i].EntryID || !bytes.Equal(a.Heap[i].Element, b.Heap[i].Element) {
			return false
		}
	}
	for i := range a.Keyed {
		if a.Keyed[i].Key != b.Keyed[i].Key || !bytes.Equal(a.Keyed[i].Element, b.Keyed[i].Element) {
			return false
		}
	}
	return true
}

// FuzzManyArgWalkerMatchesMarshalRoundTrip: for any bytes, the raw walker accepts exactly when an
// unmarshal into the matching Go document followed by a marshal gives the same bytes, and then reads
// the same items (GAP-47 §5.3, the U32c rule without three passes over the arg).
func FuzzManyArgWalkerMatchesMarshalRoundTrip(f *testing.F) {
	shapes := []verbShape{shapeElements, shapeHeapElements, shapeKeyedElements}
	elements := manyElements(f, 3)
	seeds := [][]byte{
		mustManyArg(f)(ElementsArg(elements)),
		mustManyArg(f)(HeapElementsArg(manyHeap(f, 3))),
		mustManyArg(f)(KeyedElementsArg(manyKeyed(f, 3))),
		mustManyArg(f)(ElementsArg(manyElements(f, 12))),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.A{}}}),
		u63Doc(f, bson.D{{Key: "vs", Value: nil}}),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.A{nil}}}),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.A{[]byte{}}}}),
		u63Doc(f, bson.D{{Key: "kvs", Value: bson.A{bson.D{{Key: "k", Value: "a"}, {Key: "v", Value: nil}}}}}),
		u63Doc(f, bson.D{{Key: "kvs", Value: bson.A{nil}}}),
		u63Doc(f, bson.D{{Key: "es", Value: bson.A{bson.D{{Key: "p", Value: int32(1)}, {Key: "e", Value: "a"}, {Key: "v", Value: elements[0]}}}}}),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.D{{Key: "0", Value: elements[0]}}}}),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.D{{Key: "1", Value: elements[0]}}}}),
		u63Doc(f, bson.D{{Key: "vs", Value: bson.A{elements[0]}}, {Key: "x", Value: int32(1)}}),
	}
	for _, seed := range seeds {
		for shape := range shapes {
			f.Add(byte(shape), seed)
		}
	}
	f.Fuzz(func(t *testing.T, which byte, arg []byte) {
		shape := shapes[int(which)%len(shapes)]
		want, oracle := manyOracleAccepts(shape, arg)
		got, err := manyWalked(shape, arg)
		walker := err == nil
		if walker != oracle {
			t.Fatalf("shape %v, arg %x: the walker accepts = %v (%v), the marshal round trip accepts = %v", shape, arg, walker, err, oracle)
		}
		if walker && !sameManyItems(got, want) {
			t.Fatalf("shape %v, arg %x: the walker read %+v and the round trip %+v", shape, arg, got, want)
		}
	})
}

// TestManyArgWalkerMatchesTheRoundTripOnMutations runs the fuzz rule over seeded random mutations,
// so the ordinary test run holds it too.
func TestManyArgWalkerMatchesTheRoundTripOnMutations(t *testing.T) {
	shapes := []verbShape{shapeElements, shapeHeapElements, shapeKeyedElements}
	seeds := map[verbShape][]byte{
		shapeElements:      mustManyArg(t)(ElementsArg(manyElements(t, 4))),
		shapeHeapElements:  mustManyArg(t)(HeapElementsArg(manyHeap(t, 4))),
		shapeKeyedElements: mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 4))),
	}
	rng := rand.New(rand.NewSource(4747))
	accepted := 0
	for i := 0; i < 60_000; i++ {
		shape := shapes[i%len(shapes)]
		arg := bytes.Clone(seeds[shapes[rng.Intn(len(shapes))]])
		for flips := 1 + rng.Intn(3); flips > 0; flips-- {
			arg[rng.Intn(len(arg))] ^= byte(1 << rng.Intn(8))
		}
		if rng.Intn(8) == 0 {
			arg = arg[:rng.Intn(len(arg))]
		}
		want, oracle := manyOracleAccepts(shape, arg)
		got, err := manyWalked(shape, arg)
		if (err == nil) != oracle {
			t.Fatalf("shape %v, arg %x: walker %v, round trip accepts %v", shape, arg, err, oracle)
		}
		if oracle {
			accepted++
			if !sameManyItems(got, want) {
				t.Fatalf("shape %v, arg %x: the walker read %+v and the round trip %+v", shape, arg, got, want)
			}
		}
	}
	if accepted == 0 {
		t.Fatal("no mutation was accepted: the comparison never ran on an accepted arg")
	}
}

// TestManyArgRefusesCountAndBytes: 0 and 1,001 elements and an arg of 1 MiB + 1 byte are refused
// with R1a and R1's words, by the encoder, by the owner's decoder and at the edge.
func TestManyArgRefusesCountAndBytes(t *testing.T) {
	const r1 = "push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has %d elements in %d bytes. Nothing was written. Split the elements into calls of at most 1000 elements and 1 MiB each; the elements of one call are written together or not at all."
	const r1a = "push many takes 1 to 1000 elements and this one has none. Nothing was written. Send at least one element, or leave the call out."
	empty := u63Doc(t, bson.D{{Key: "vs", Value: bson.A{}}})
	tooMany := u63Doc(t, bson.D{{Key: "vs", Value: func() bson.A {
		var items bson.A
		for _, element := range manyElements(t, 1001) {
			items = append(items, element)
		}
		return items
	}()}})
	// Two elements whose arg is one byte over 1 MiB: 14 + (7+1+a) + (7+1+b) = 1048577.
	big := [][]byte{make([]byte, 1<<19), nil}
	big[0][0] = 1
	big[1] = make([]byte, (1<<20)+1-14-8-8-len(big[0]))
	big[1][0] = 1
	oversize := u63Doc(t, bson.D{{Key: "vs", Value: bson.A{big[0], big[1]}}})
	if len(oversize) != (1<<20)+1 {
		t.Fatalf("the oversize arg is %d bytes, want %d", len(oversize), (1<<20)+1)
	}
	cases := map[string]struct {
		arg    []byte
		encode func() ([]byte, error)
		want   string
	}{
		"empty":     {empty, func() ([]byte, error) { return ElementsArg(nil) }, r1a},
		"1,001":     {tooMany, func() ([]byte, error) { return ElementsArg(manyElements(t, 1001)) }, fmt.Sprintf(r1, 1001, len(tooMany))},
		"1 MiB + 1": {oversize, func() ([]byte, error) { return ElementsArg(big) }, fmt.Sprintf(r1, 2, len(oversize))},
	}
	for name, tc := range cases {
		if _, err := tc.encode(); err == nil || err.Error() != tc.want {
			t.Errorf("%s: the encoder says %v\nwant %s", name, err, tc.want)
		}
		_, err := decodeManyArg(shapeElements, tc.arg)
		var refused *manyArgError
		if !errors.As(err, &refused) || refused.text("push many", "vs", "") != tc.want {
			t.Errorf("%s: the owner's decoder says %v\nwant %s", name, err, tc.want)
		}
		err = ringCheckVerbArg(cluster.VerbPushMany, tc.arg)
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument || coded.Message != tc.want {
			t.Errorf("%s: the edge says %v\nwant %s", name, err, tc.want)
		}
	}
	// The bounds themselves are taken.
	if err := ringCheckVerbArg(cluster.VerbPushMany, mustManyArg(t)(ElementsArg(manyElements(t, 1000)))); err != nil {
		t.Errorf("1,000 elements at the edge: %v", err)
	}
	if err := ringCheckVerbArg(cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 1)))); err != nil {
		t.Errorf("one put at the edge: %v", err)
	}
}

// TestManyArgItemRefusalNamesTheIndex: R2 at the edge and in the owner's decoder names the element
// by its index and gives the single verb's reason.
func TestManyArgItemRefusalNamesTheIndex(t *testing.T) {
	keyed := manyKeyed(t, 10)
	keyed[7].Key = strings.Repeat("k", 1025)
	arg := u63Doc(t, bson.D{{Key: "kvs", Value: func() bson.A {
		var items bson.A
		for _, element := range keyed {
			items = append(items, bson.D{{Key: "k", Value: element.Key}, {Key: "v", Value: element.Element}})
		}
		return items
	}()}})
	want := `put many on field 3 of bucket 41: element 7 (kvs[7]): "k" is 1025 bytes and must be 1 to 1024 bytes. Nothing was written: no element of this call is stored. Fix element 7 and send the whole call again.`
	op := cluster.Op{Class: cluster.OpStoreVerb, BucketID: 41, Fields: []cluster.FieldOp{{FieldID: 3, Verb: cluster.VerbPutMany, Value: arg}}}
	if err := ringCheckWrite(op); err == nil || err.Error() != want {
		t.Errorf("the edge says %v\nwant %s", err, want)
	}
	_, err := decodeManyArg(shapeKeyedElements, arg)
	var refused *manyArgError
	if !errors.As(err, &refused) || refused.text("put many", "kvs", "field 3 of bucket 41") != want {
		t.Errorf("the owner's decoder says %v\nwant %s", err, want)
	}
	if _, err := KeyedElementsArg(keyed); err == nil || !strings.Contains(err.Error(), "element 7 (kvs[7])") {
		t.Errorf("the encoder says %v, want element 7 named", err)
	}
	heap := manyHeap(t, 4)
	heap[2].Priority = math.MinInt64
	if _, err := HeapElementsArg(heap); err == nil || !strings.Contains(err.Error(), "element 2 (es[2]): \"p\" is -9223372036854775808") {
		t.Errorf("the heap encoder says %v, want element 2's priority named", err)
	}
}

// TestEdgeCheckOfManyArgDoesNotRoundTrip: the edge check of a 1,000-element put many walks the arg
// in place. The generic check unmarshals it into a bson.D and marshals it again, about 9,000
// allocations for this arg; the walker takes a handful.
func TestEdgeCheckOfManyArgDoesNotRoundTrip(t *testing.T) {
	arg := mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 1000)))
	allocs := testing.AllocsPerRun(20, func() {
		if err := ringCheckVerbArg(cluster.VerbPutMany, arg); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 16 {
		t.Fatalf("the edge check of a 1,000-element put many made %.0f allocations, want at most 16: it is not walking the arg in place", allocs)
	}
}
