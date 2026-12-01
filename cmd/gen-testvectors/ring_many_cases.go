package main

import (
	"encoding/binary"
	"errors"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// manyVectors are the exchanges of push many (verb 6) and put many (verb 7), GAP-47 build 1b: a push many on a
// fifoStore, on a heapStore, a put many, a deduped retry of it, and the two refusals a driver meets: a key
// named twice (R3, given by the owner) and 1,001 elements (R1, given at the edge). They come last, so no earlier
// request id moves (TestPublishedRowsKeepTheirIdentity, TestRowsOnNextKeepTheirIdentity).
func (b *ringBuilder) manyVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98400}
	applied := func() wire.RingReply {
		position.Seq++
		at := position
		return wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &at}
	}
	request := func(field uint16, verb byte, arg []byte) []byte {
		return b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: hc.Op{BucketID: classBucketID, DeclVersion: 1,
			SchemaVersionSeen: 1, EncID: encID, Class: hc.OpStoreVerb, Fields: []hc.FieldOp{{FieldID: field, Verb: verb, Value: arg}}}}))
	}
	exchange := func(name, notes string, request []byte, reply wire.RingReply) {
		b.exchange(name, notes, transport.OpRingKeyed, nil, request, ringReplyFields, b.must(wire.EncodeRingReply(stamp(reply))))
	}

	purchases := [][]byte{ringDoc("Item", "coffee", "Qty", int32(1)), ringDoc("Item", "tea", "Qty", int32(2)), ringDoc("Item", "cake", "Qty", int32(1))}
	exchange("ring store: push many to a fifoStore", "Verb 6 push many on a fifoStore or lifoStore takes {vs: [v, ...]}: 1 to 1000 elements, each a BSON document, in an arg of at most 1 MiB, appended in list order (the last element of a lifoStore's list pops first). The operation is written whole or not at all, with one position and one acknowledgement; the reply is the write acknowledgement a single push gives, with no count.",
		request(classQueueField, hc.VerbPushMany, b.must(wire.ElementsArg(purchases))), applied())

	exchange("ring store: push many to a heapStore", "Verb 6 push many on a heapStore takes {es: [{p, e, v}, ...]}: each item is byte for byte the arg of a single heap push. The client chooses every entry id; an entry already stored at the same priority and id is overwritten, and a (priority, entry id) pair named twice in one list is refused. The reply is the write acknowledgement.",
		request(classHeapField, hc.VerbPushMany, b.must(wire.HeapElementsArg([]store.HeapElement{
			{Priority: 7, EntryID: "job-1", Element: ringDoc("Task", "send", "Tries", int32(0))},
			{Priority: 3, EntryID: "job-2", Element: ringDoc("Task", "resize", "Tries", int32(0))},
			{Priority: 7, EntryID: "job-3", Element: ringDoc("Task", "index", "Tries", int32(1))}}))), applied())

	friends := []store.KeyedElement{
		{Key: "grace", Element: ringDoc("Since", int32(2024))},
		{Key: "alan", Element: ringDoc("Since", int32(2023))},
		{Key: "linus", Element: ringDoc("Since", int32(2022))}}
	putRequest := request(classHashField, hc.VerbPutMany, b.must(wire.KeyedElementsArg(friends)))
	putReply := applied()
	exchange("ring store: put many to a hashStore", "Verb 7 put many on a hashStore or btreeStore takes {kvs: [{k, v}, ...]}: each item is byte for byte the arg of a single put, and an element already stored under a key is replaced. All of the list is written or none of it; the reply is the write acknowledgement a single put gives.",
		putRequest, putReply)

	retry := putReply
	retry.Deduped = true
	exchange("ring store: a deduped retry of a put many", "A retry of a push many or put many under the request id the dedupe window still holds, with the same list, is answered deduped true with the first answer's position, and nothing is written twice. The same request id with another list is refused. Outside the window a retry applies again: harmless for put many, a duplicate for push many.",
		putRequest, retry)

	target := `field "Friends" of bucket "User" in database "app"`
	repeated := []store.KeyedElement{friends[0], friends[1], {Key: "grace", Element: ringDoc("Since", int32(2025))}}
	// The arg a driver's encoder never writes for this list is bytes the owner reads, so the row is built from the
	// document the encoder writes for a list with a repeat: the encoder leaves a repeat to the owner.
	b.refused("ring store: put many refused, a key named twice", "A list that names one key twice is refused by the owner before any position is taken, naming both indexes: last-wins would hide a loader that wrote one key twice. Nothing was written, and the text says to give each key once. INVALID_ARGUMENT.",
		transport.OpRingKeyed, nil, request(classHashField, hc.VerbPutMany, b.must(wire.KeyedElementsArg(repeated))),
		wire.RingError{Code: hc.CodeInvalidArgument, Message: wire.ManyRepeatedKeyRefusal("put many", target, 0, 2, "grace")}, "both name key")

	// 1,001 minimal documents: a driver's encoder refuses this list, so the arg is written from the wire document.
	items := make(bson.A, wire.MaxManyElements+1)
	elements := make([][]byte, len(items))
	for i := range items {
		items[i] = primitive.Binary{Data: []byte{5, 0, 0, 0, 0}}
		elements[i] = []byte{5, 0, 0, 0, 0}
	}
	oversized := b.must(bson.Marshal(bson.D{{Key: "vs", Value: items}}))
	// The server's own encoder refuses the list with R1 in the words the edge gives it.
	var tooLarge *hc.Error
	if _, err := wire.ElementsArg(elements); !errors.As(err, &tooLarge) {
		b.fail("the server's encoder does not refuse %d elements with a coded error: %v", len(elements), err)
		return
	}
	// The server's strict decoder refuses this request whole, so the row is the frame the edge answers with one
	// OpError: the payload is the client prologue and the op body, written without the check that refuses it.
	body := b.must(hc.EncodeClientOp(hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID, Class: hc.OpStoreVerb,
		Fields: []hc.FieldOp{{FieldID: classQueueField, Verb: hc.VerbPushMany, Value: oversized}}}))
	frame := binary.BigEndian.AppendUint64(nil, prologue.Epoch)
	frame = binary.BigEndian.AppendUint64(frame, prologue.StateSeq)
	frame = binary.BigEndian.AppendUint32(frame, prologue.DeadlineMs)
	b.refusedWhole("ring store: push many refused, more than 1000 elements", "More than 1000 elements, or an arg over 1 MiB, is INVALID_ARGUMENT at the edge, before the request is routed, and the text says to split the elements into calls of at most 1000 elements and 1 MiB. Nothing was written. A driver checks the same bounds before it sends, so a typed API never forms this frame.",
		transport.OpRingKeyed, append(frame, body...),
		wire.RingError{Code: hc.CodeInvalidArgument, Message: tooLarge.Message}, "takes 1 to 1000 elements")
}
