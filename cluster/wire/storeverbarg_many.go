package wire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// MaxManyElements is the most elements one push many or put many carries (GAP-47 §3), written into
// server-limits.json for the drivers to pin: it keeps the
// work under the pair lock to a few milliseconds and the batch far below Badger's entry count.
const MaxManyElements = 1000

// What push many and put many take, in the words their refusals give (GAP-47 §5.6, R7).
const (
	pushManyTakes = "a fifoStore or lifoStore field with {vs: [v, …]}, or a heapStore field with {es: [{p, e, v}, …]}"
	putManyTakes  = "a hashStore or btreeStore field with {kvs: [{k, v}, …]}"
)

// The wire documents of the many-element args: one member, an array whose every item is byte for
// byte the single verb's arg (GAP-47 §2.1). They are the encoders' layout and the walker's oracle.
type (
	elementsArgDoc struct {
		Vs [][]byte `bson:"vs"`
	}
	heapElementsArgDoc struct {
		Es []heapPushArgDoc `bson:"es"`
	}
	keyedElementsArgDoc struct {
		Kvs []putArgDoc `bson:"kvs"`
	}
)

// manyArg is a decoded many-element arg; only the list of its shape is set. Every element is a slice
// of the arg it was read from.
type manyArg struct {
	Elements [][]byte
	Heap     []store.HeapElement
	Keyed    []store.KeyedElement
}

// count is the number of elements the arg carries.
func (m manyArg) count() int { return len(m.Elements) + len(m.Heap) + len(m.Keyed) }

// manyItem is one item of a many-element arg as the walker reads it, in place: key is the k of a
// kvs item or the e of an es item, element its v (nil for a BSON null).
type manyItem struct {
	priority int64
	key      []byte
	element  []byte
}

// manyVerb reports whether verb is push many or put many.
func manyVerb(verb byte) bool { return verb == cluster.VerbPushMany || verb == cluster.VerbPutMany }

// manyListName is the member that holds the list of shape.
func manyListName(shape verbShape) string {
	switch shape {
	case shapeHeapElements:
		return "es"
	case shapeKeyedElements:
		return "kvs"
	}
	return "vs"
}

// manyVerbName is the verb a many-element shape belongs to, as a refusal names it.
func manyVerbName(shape verbShape) string {
	if shape == shapeKeyedElements {
		return "put many"
	}
	return "push many"
}

// manyRefusalKind is which of the refusals of GAP-47 §5.6 a many-element arg met.
type manyRefusalKind int

const (
	// manyTooLarge is R1: more than MaxManyElements elements or an arg over maxVerbArgBytes.
	manyTooLarge manyRefusalKind = iota + 1
	// manyEmpty is R1a: a list with no element.
	manyEmpty
	// manyLayout is an arg whose own layout (the one member and its array) is not the encoder's.
	manyLayout
	// manyElementBad is R2: one element's layout or value.
	manyElementBad
)

// manyArgError is a refused many-element arg. The owner holds ids and the edge holds less, so the
// words that name the field are added by whoever gives the refusal (text).
type manyArgError struct {
	kind  manyRefusalKind
	verb  string
	list  string
	index int
	// reason is the element's or the layout's own reason, as the single verb gives it.
	reason string
	// elements and bytes are what an R1 arg holds.
	elements, bytes int
}

// Error implements error, naming no field.
func (e *manyArgError) Error() string { return e.text(e.verb, e.list, "") }

// text is the refusal in the words of GAP-47 §5.6. target names the field ("field "Purchases" of
// bucket "User" in database "app"", or "field 3 of bucket 41"); "" leaves it out.
func (e *manyArgError) text(verb, list, target string) string {
	on := verb
	if target != "" {
		on = verb + " on " + target
	}
	switch e.kind {
	case manyTooLarge:
		return fmt.Sprintf("%s takes 1 to %d elements and an arg of at most %d bytes in one call, and this one has %d elements in %d bytes. "+
			"Nothing was written. Split the elements into calls of at most %d elements and 1 MiB each; the elements of one call are written together or not at all.",
			verb, MaxManyElements, maxVerbArgBytes, e.elements, e.bytes, MaxManyElements)
	case manyEmpty:
		return fmt.Sprintf("%s takes 1 to %d elements and this one has none. Nothing was written. Send at least one element, or leave the call out.", verb, MaxManyElements)
	case manyElementBad:
		return fmt.Sprintf("%s: element %d (%s[%d]): %s. Nothing was written: no element of this call is stored. Fix element %d and send the whole call again.",
			on, e.index, list, e.index, e.reason, e.index)
	}
	takes := pushManyTakes
	if verb == "put many" {
		takes = putManyTakes
	}
	return fmt.Sprintf("%s: the arg is not the layout %s takes: %s. Nothing was written. %s takes %s, every item exactly as the single verb's arg; the driver's encoder writes that layout",
		on, verb, e.reason, verb, takes)
}

// decimalDigits is the number of decimal digits of a non-negative i: the length of its array key.
func decimalDigits(i int) int {
	digits := 1
	for ; i >= 10; i /= 10 {
		digits++
	}
	return digits
}

// elementsArgSize is the encoded size of {vs} over elements (GAP-47 §2.1): 14 + Σ (7 + d(i) + len(v_i)).
func elementsArgSize(elements [][]byte) int {
	size := 14
	for i, element := range elements {
		size += 7 + decimalDigits(i) + len(element)
	}
	return size
}

// heapElementsArgSize is the encoded size of {es}: 14 + Σ (34 + d(i) + len(e_i) + len(v_i)).
func heapElementsArgSize(entries []store.HeapElement) int {
	size := 14
	for i, entry := range entries {
		size += 34 + decimalDigits(i) + len(entry.EntryID) + len(entry.Element)
	}
	return size
}

// keyedElementsArgSize is the encoded size of {kvs}: 15 + Σ (23 + d(i) + len(k_i) + len(v_i)).
func keyedElementsArgSize(elements []store.KeyedElement) int {
	size := 15
	for i, element := range elements {
		size += 23 + decimalDigits(i) + len(element.Key) + len(element.Element)
	}
	return size
}

// manyEncodeRefusal is R1 or R1a for a list of count elements whose arg would be size bytes.
func manyEncodeRefusal(shape verbShape, count, size int) error {
	switch {
	case count == 0:
		return manyRefusal(shape, &manyArgError{kind: manyEmpty})
	case count > MaxManyElements || size > maxVerbArgBytes:
		return manyRefusal(shape, &manyArgError{kind: manyTooLarge, elements: count, bytes: size})
	}
	return nil
}

// manyRefusal is refused as the INVALID_ARGUMENT an encoder returns, naming no field.
func manyRefusal(shape verbShape, refused *manyArgError) error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: refused.text(manyVerbName(shape), manyListName(shape), "")}
}

// manyElementRefusal is R2 for element index of a list being encoded.
func manyElementRefusal(shape verbShape, index int, reason string) error {
	return manyRefusal(shape, &manyArgError{kind: manyElementBad, index: index, reason: reason})
}

func marshalManyArg(doc any) ([]byte, error) {
	arg, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encoding a many-element store verb arg: %w", err)
	}
	return arg, nil
}

// ElementsArg is the {vs: [v, …]} arg of a push many to a fifoStore or lifoStore: 1 to 1,000
// elements in an arg of at most 1 MiB, each a non-empty BSON document, appended in list order.
func ElementsArg(elements [][]byte) ([]byte, error) {
	if err := manyEncodeRefusal(shapeElements, len(elements), elementsArgSize(elements)); err != nil {
		return nil, err
	}
	for i, element := range elements {
		if reason := verbElementReason(element); reason != "" {
			return nil, manyElementRefusal(shapeElements, i, reason)
		}
	}
	return marshalManyArg(elementsArgDoc{Vs: elements})
}

// HeapElementsArg is the {es: [{p, e, v}, …]} arg of a push many to a heapStore: each item is the
// arg a single heap push of that entry takes.
func HeapElementsArg(entries []store.HeapElement) ([]byte, error) {
	if err := manyEncodeRefusal(shapeHeapElements, len(entries), heapElementsArgSize(entries)); err != nil {
		return nil, err
	}
	items := make([]heapPushArgDoc, len(entries))
	for i, entry := range entries {
		if reason := manyItemReason(shapeHeapElements, manyItem{priority: entry.Priority, key: []byte(entry.EntryID), element: entry.Element}); reason != "" {
			return nil, manyElementRefusal(shapeHeapElements, i, reason)
		}
		items[i] = heapPushArgDoc{P: entry.Priority, E: entry.EntryID, V: entry.Element}
	}
	return marshalManyArg(heapElementsArgDoc{Es: items})
}

// KeyedElementsArg is the {kvs: [{k, v}, …]} arg of a put many to a hashStore or btreeStore: each
// item is the arg a single put of that key takes. A key named twice is refused by the owner.
func KeyedElementsArg(elements []store.KeyedElement) ([]byte, error) {
	if err := manyEncodeRefusal(shapeKeyedElements, len(elements), keyedElementsArgSize(elements)); err != nil {
		return nil, err
	}
	items := make([]putArgDoc, len(elements))
	for i, element := range elements {
		if reason := manyItemReason(shapeKeyedElements, manyItem{key: []byte(element.Key), element: element.Element}); reason != "" {
			return nil, manyElementRefusal(shapeKeyedElements, i, reason)
		}
		items[i] = putArgDoc{K: element.Key, V: element.Element}
	}
	return marshalManyArg(keyedElementsArgDoc{Kvs: items})
}

// manyItemReason is why one element is refused, in the single verb's words and its order of
// checks (priority, then the key, then the element), "" when it is taken.
func manyItemReason(shape verbShape, item manyItem) string {
	switch shape {
	case shapeHeapElements:
		if reason := verbPriorityReason(item.priority); reason != "" {
			return reason
		}
		if reason, _ := verbKeyReason("e", len(item.key), utf8.Valid(item.key)); reason != "" {
			return reason
		}
	case shapeKeyedElements:
		if reason, _ := verbKeyReason("k", len(item.key), utf8.Valid(item.key)); reason != "" {
			return reason
		}
	}
	return verbElementReason(item.element)
}

// manyCheck runs manyItemReason over the items a walk visits and keeps the first refused one.
type manyCheck struct {
	shape  verbShape
	index  int
	reason string
}

func (c *manyCheck) visit(index int, item manyItem) {
	if c.reason == "" {
		c.index, c.reason = index, manyItemReason(c.shape, item)
	}
}

// manyBoundsRefusal orders the checks of GAP-47 §5.2 step 2 over a walk of an arg of size bytes
// that read count items: the size (R1), the layout, then the count (R1 and R1a). nil when all pass.
func manyBoundsRefusal(shape verbShape, size, count int, walkErr *manyArgError) *manyArgError {
	verb, list := manyVerbName(shape), manyListName(shape)
	switch {
	case size > maxVerbArgBytes:
		return &manyArgError{kind: manyTooLarge, verb: verb, list: list, elements: count, bytes: size}
	case walkErr != nil:
		walkErr.verb, walkErr.list = verb, list
		return walkErr
	case count == 0:
		return &manyArgError{kind: manyEmpty, verb: verb, list: list}
	case count > MaxManyElements:
		return &manyArgError{kind: manyTooLarge, verb: verb, list: list, elements: count, bytes: size}
	}
	return nil
}

// decodeManyArg reads a many-element arg of shape and checks it in the order of GAP-47 §5.2 steps 2
// and 3: size, layout, count, then each element's own checks in index order. A refusal is a
// *manyArgError. Repeated keys are the owner's check (R3) and the field store's, not the decoder's.
func decodeManyArg(shape verbShape, arg []byte) (manyArg, error) {
	decoded, elementBad, refused := readManyArg(shape, arg)
	switch {
	case refused != nil:
		return manyArg{}, refused
	case elementBad != nil:
		return manyArg{}, elementBad
	}
	return decoded, nil
}

// readManyArg reads a many-element arg of shape: refused is the size, layout or count refusal of
// step 2, and otherwise elementBad is the lowest element its own checks refuse (R2), nil when none
// is. The owner orders R2 among the other per-element checks itself.
func readManyArg(shape verbShape, arg []byte) (decoded manyArg, elementBad, refused *manyArgError) {
	check := manyCheck{shape: shape}
	count, walkErr := walkManyArg(shape, arg, func(index int, item manyItem) {
		if index >= MaxManyElements {
			return // counted for R1, never kept
		}
		switch shape {
		case shapeElements:
			decoded.Elements = append(decoded.Elements, item.element)
		case shapeHeapElements:
			decoded.Heap = append(decoded.Heap, store.HeapElement{Priority: item.priority, EntryID: string(item.key), Element: item.element})
		default:
			decoded.Keyed = append(decoded.Keyed, store.KeyedElement{Key: string(item.key), Element: item.element})
		}
		check.visit(index, item)
	})
	if refused := manyBoundsRefusal(shape, len(arg), count, walkErr); refused != nil {
		return manyArg{}, nil, refused
	}
	if check.reason != "" {
		elementBad = &manyArgError{kind: manyElementBad, verb: manyVerbName(shape), list: manyListName(shape), index: check.index, reason: check.reason}
	}
	return decoded, elementBad, nil
}

// manyShapeOfArg is the shape of a verb 6 or 7 arg before its store type is known: put many is
// {kvs}, and push many is {es} when that is its member's name and {vs} otherwise. The owner holds
// the shape to the field's store type.
func manyShapeOfArg(verb byte, arg []byte) verbShape {
	if verb == cluster.VerbPutMany {
		return shapeKeyedElements
	}
	members := arg[min(len(arg), 4):]
	if bytes.HasPrefix(members, []byte{bsonArray, 'e', 's', 0}) || bytes.HasPrefix(members, []byte{bsonNull, 'e', 's', 0}) {
		return shapeHeapElements
	}
	return shapeElements
}

// manyArgCount is the number of elements an applied verb 6 or 7 arg carries. The owner's decoder
// accepted the arg before it was applied, so the walk refuses nothing and its count is the list's.
func manyArgCount(verb byte, arg []byte) int {
	count, refused := walkManyArg(manyShapeOfArg(verb, arg), arg, func(int, manyItem) {})
	if refused != nil {
		return 0
	}
	return count
}

// manyEdgeTarget names the field of a request at the edge, which knows ids and no names.
type manyEdgeTarget struct {
	fieldID  uint16
	bucketID uint64
	known    bool
}

func (t manyEdgeTarget) String() string {
	if !t.known {
		return ""
	}
	return fmt.Sprintf("field %d of bucket %d", t.fieldID, t.bucketID)
}

// ringCheckManyArg is the edge check of a push many or put many arg (GAP-47 §5.1): the walker in
// place, so the refusals R1, R1a and R2 are given before any routing in the owner's words, without
// the generic unmarshal and marshal of the arg. Verb 6's member name tells {vs} from {es}; the
// owner later holds the shape to the field's store type.
func ringCheckManyArg(verb byte, arg []byte, target manyEdgeTarget) error {
	shape := manyShapeOfArg(verb, arg)
	check := manyCheck{shape: shape}
	count, walkErr := walkManyArg(shape, arg, check.visit)
	refused := manyBoundsRefusal(shape, len(arg), count, walkErr)
	if refused == nil && check.reason != "" {
		refused = &manyArgError{kind: manyElementBad, index: check.index, reason: check.reason}
	}
	if refused == nil {
		return nil
	}
	return ringRefusal("%s", refused.text(manyVerbName(shape), manyListName(shape), target.String()))
}

// BSON type bytes the walker reads.
const (
	bsonDocument byte = 0x03
	bsonArray    byte = 0x04
	bsonBinary   byte = 0x05
	bsonString   byte = 0x02
	bsonNull     byte = 0x0A
	bsonInt64    byte = 0x12
)

// rawReader reads BSON in place, every length checked against the bytes left.
type rawReader struct {
	buf []byte
	pos int
}

func (r *rawReader) done() bool { return r.pos == len(r.buf) }

func (r *rawReader) take(n int) ([]byte, bool) {
	if n < 0 || n > len(r.buf)-r.pos {
		return nil, false
	}
	out := r.buf[r.pos : r.pos+n : r.pos+n]
	r.pos += n
	return out, true
}

func (r *rawReader) readByte() (byte, bool) {
	out, ok := r.take(1)
	if !ok {
		return 0, false
	}
	return out[0], true
}

func (r *rawReader) int32() (int, bool) {
	out, ok := r.take(4)
	if !ok {
		return 0, false
	}
	return int(int32(binary.LittleEndian.Uint32(out))), true
}

// cstring reads a member name and reports whether it is want.
func (r *rawReader) cstring(want []byte) bool {
	end := bytes.IndexByte(r.buf[r.pos:], 0)
	if end < 0 {
		return false
	}
	name := r.buf[r.pos : r.pos+end]
	r.pos += end + 1
	return bytes.Equal(name, want)
}

// document reads an embedded document or array: its length, its members and its terminator. The
// returned reader holds the members only.
func (r *rawReader) document() (rawReader, bool) {
	length, ok := r.int32()
	if !ok || length < 5 {
		return rawReader{}, false
	}
	body, ok := r.take(length - 4)
	if !ok || body[len(body)-1] != 0 {
		return rawReader{}, false
	}
	return rawReader{buf: body[:len(body)-1]}, true
}

// stringValue reads a BSON string: its length with the NUL, its bytes, the NUL.
func (r *rawReader) stringValue() ([]byte, bool) {
	length, ok := r.int32()
	if !ok || length < 1 {
		return nil, false
	}
	body, ok := r.take(length)
	if !ok || body[length-1] != 0 {
		return nil, false
	}
	return body[:length-1], true
}

// elementValue reads the v of an item, typed t: a binary of subtype 0 or a null, which a nil
// []byte marshals to. Any other subtype re-encodes as subtype 0, so it is refused.
func (r *rawReader) elementValue(t byte) ([]byte, bool) {
	switch t {
	case bsonNull:
		return nil, true
	case bsonBinary:
		length, ok := r.int32()
		if !ok {
			return nil, false
		}
		if subtype, ok := r.readByte(); !ok || subtype != 0 {
			return nil, false
		}
		return r.take(length)
	}
	return nil, false
}

// member reads the type byte and the name of the next member and reports whether the name is want.
func (r *rawReader) member(want []byte) (byte, bool) {
	t, ok := r.readByte()
	if !ok {
		return 0, false
	}
	return t, r.cstring(want)
}

var (
	memberK = []byte("k")
	memberE = []byte("e")
	memberP = []byte("p")
	memberV = []byte("v")
)

// walkManyArg reads a many-element arg of shape in place and calls visit with each item in index
// order. It accepts exactly the bytes the encoder writes for some list, the U32c rule: the document
// is one member of the shape's name holding an array (or a null, which an empty Go list marshals
// to), array keys "0", "1", … in order, each item of the exact type and inner layout, binary
// subtype 0, no trailing byte (FuzzManyArgWalkerMatchesMarshalRoundTrip holds it to an unmarshal
// and marshal of the Go document). It returns the number of items read, which on a refusal is the
// number read before it. It neither checks the count nor the elements' own limits;
// decodeManyArg and ringCheckManyArg do.
func walkManyArg(shape verbShape, arg []byte, visit func(index int, item manyItem)) (int, *manyArgError) {
	list := manyListName(shape)
	layout := func(format string, args ...any) *manyArgError {
		return &manyArgError{kind: manyLayout, reason: fmt.Sprintf(format, args...)}
	}
	outer := rawReader{buf: arg}
	length, ok := outer.int32()
	if !ok || length != len(arg) || length < 5 || arg[length-1] != 0 {
		return 0, layout("it is not one BSON document (%d bytes)", len(arg))
	}
	body := rawReader{buf: arg[4 : length-1]}
	t, named := body.member([]byte(list))
	if !named {
		return 0, layout("its one member must be %q", list)
	}
	if t == bsonNull && body.done() {
		return 0, nil
	}
	if t != bsonArray {
		return 0, layout("%q must be an array", list)
	}
	items, ok := body.document()
	if !ok || !body.done() {
		return 0, layout("%q must be one array and the document's only member", list)
	}
	var digits [20]byte
	count := 0
	for !items.done() {
		itemType, ok := items.readByte()
		if !ok || !items.cstring(strconv.AppendInt(digits[:0], int64(count), 10)) {
			return count, layout("the items of %q must be keyed 0, 1, 2 … in order", list)
		}
		item, ok := readManyItem(shape, &items, itemType)
		if !ok {
			return count, &manyArgError{kind: manyElementBad, index: count, reason: "it is not the layout of " + manyItemLayout(shape)}
		}
		visit(count, item)
		count++
	}
	return count, nil
}

// manyItemLayout words what one item of shape is.
func manyItemLayout(shape verbShape) string {
	switch shape {
	case shapeHeapElements:
		return "an es item, {p: int64, e: string, v: binary}"
	case shapeKeyedElements:
		return "a kvs item, {k: string, v: binary}"
	}
	return "a vs item, a binary of subtype 0"
}

// readManyItem reads one item typed itemType of shape.
func readManyItem(shape verbShape, items *rawReader, itemType byte) (manyItem, bool) {
	if shape == shapeElements {
		element, ok := items.elementValue(itemType)
		return manyItem{element: element}, ok
	}
	if itemType != bsonDocument {
		return manyItem{}, false
	}
	doc, ok := items.document()
	if !ok {
		return manyItem{}, false
	}
	var item manyItem
	if shape == shapeHeapElements {
		if t, ok := doc.member(memberP); !ok || t != bsonInt64 {
			return manyItem{}, false
		}
		priority, ok := doc.take(8)
		if !ok {
			return manyItem{}, false
		}
		item.priority = int64(binary.LittleEndian.Uint64(priority))
	}
	keyName := memberK
	if shape == shapeHeapElements {
		keyName = memberE
	}
	if t, ok := doc.member(keyName); !ok || t != bsonString {
		return manyItem{}, false
	}
	if item.key, ok = doc.stringValue(); !ok {
		return manyItem{}, false
	}
	t, ok := doc.member(memberV)
	if !ok {
		return manyItem{}, false
	}
	if item.element, ok = doc.elementValue(t); !ok || !doc.done() {
		return manyItem{}, false
	}
	return item, true
}
