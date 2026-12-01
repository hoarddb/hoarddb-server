package main

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The fixtures of classVectors: the bucket of the first keyed vectors, its hashStore field (the one their
// store reads name) and a fifoStore field for the verbs and leases a hashStore does not take.
const (
	classBucketID   uint64 = 0x1f4a2c9b7de30015
	classHashField  uint16 = 4
	classQueueField uint16 = 5
)

// ringVector is a query or element vector as a nearest carries it: little-endian float32 values.
func ringVector(values ...float32) []byte {
	var out []byte
	for _, value := range values {
		out = binary.LittleEndian.AppendUint32(out, math.Float32bits(value))
	}
	return out
}

// classVectors are the keyed classes and store verbs that had no lone exchange of their own: upsert, delete,
// push, put, take, the four lease classes, store count, lease_get and nearest. With them every class and verb
// of the ring has a RING_KEYED request and its RING_REPLY (TestEveryRingClassHasAnExchangeVector). Added
// after getManyVectors, so no earlier request id moves.
func (b *ringBuilder) classVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	header := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98220}
	// applied is the acknowledgement of the next write: each one takes the next position.
	applied := func() wire.RingReply {
		position.Seq++
		at := position
		return wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &at}
	}
	write := func(name, notes string, op hc.Op, reply wire.RingReply) {
		b.exchange(name, notes, transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: op})),
			ringReplyFields, b.must(wire.EncodeRingReply(stamp(reply))))
	}
	read := func(name, notes string, form wire.RingRead, reply wire.RingReply) {
		form.BucketID, form.DeclVersion, form.SchemaVersionSeen, form.EncID = classBucketID, 1, 1, encID
		b.exchange(name, notes, transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Read: &form})),
			ringReplyFields, b.must(wire.EncodeRingReply(stamp(reply))))
	}
	found := true

	upsert := header
	upsert.Class, upsert.IDValue, upsert.Fields = hc.OpUpsert, ringStringValue("ada"), []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}
	upserted := applied()
	upserted.ID = ringReplyID("ada")
	write("ring keyed: upsert", "Write class 0x03 upsert has insert's form: the document id value, then the fields by field id. It stores the document whether or not one exists, so it is never DOCUMENT_EXISTS. The reply is insert's: write_outcome, copies_confirmed, served_by, position and the id.",
		upsert, upserted)

	remove := header
	remove.Class = hc.OpDelete
	write("ring keyed: delete", "Write class 0x04 delete carries no fields: the class byte, the 40-byte header, the document id and one trailer byte, 0x00 when the delete has no guard and asks for no document back. The reply is the write acknowledgement, with no id. A document that is not there is NOT_FOUND.",
		remove, applied())

	message := ringDoc("Item", "book", "Qty", int32(1))
	verb := func(field uint16, code byte, arg []byte) hc.Op {
		op := header
		op.Class, op.Fields = hc.OpStoreVerb, []hc.FieldOp{{FieldID: field, Verb: code, Value: arg}}
		return op
	}
	write("ring store: push", "Write class 0x05 store verb is the class byte, the 40-byte header, the document id, the 2-byte field id, the verb byte, a 4-byte arg length and the arg, a BSON document. Verb 1 push to a fifoStore or lifoStore takes {v: the element}; a heapStore's push takes {p: int64 priority, e: entry id, v: the element}. The reply is the write acknowledgement.",
		verb(classQueueField, hc.VerbPush, b.must(wire.ElementArg(message))), applied())

	entry := ringDoc("Name", "Grace")
	write("ring store: put", "Verb 4 put on a hashStore or btreeStore takes {k: the element key, v: the element} and replaces an element that has the key. The reply is the write acknowledgement.",
		verb(classHashField, hc.VerbPut, b.must(wire.PutArg("grace", entry))), applied())

	taken := applied()
	taken.Found, taken.Elements = &found, [][]byte{entry}
	write("ring store: take", "Verb 3 take on a hashStore or btreeStore takes {k: the element key} (a heapStore's takes {e: the entry id}) and removes that element. The reply is the write acknowledgement plus found and the removed element in elements; a key that is not there is found false with no elements.",
		verb(classHashField, hc.VerbTake, b.must(wire.TakeKeyArg("grace"))), taken)

	total := int64(3)
	read("ring store: store count", "Read class 0x84 store count is the class byte, the 40-byte header, the document id and the 2-byte field id, with nothing after it. The reply is count as int64, the number of elements in that store field of that document; a present zero is written. It takes no position.",
		wire.RingRead{Class: wire.RingClassStoreCount, FieldID: classQueueField}, wire.RingReply{Count: &total})

	lease := [16]byte(bytes.Repeat([]byte{0x5c}, 16))
	leaseOp := func(class byte) hc.Op {
		op := header
		op.Class, op.Fields = class, []hc.FieldOp{{FieldID: classQueueField}}
		if class != hc.OpClaim {
			op.LeaseID = lease
		}
		return op
	}
	claim := leaseOp(hc.OpClaim)
	claim.Count = 2
	claimed := applied()
	claimed.Elements, claimed.Lease = [][]byte{message, message}, lease[:]
	write("ring lease: claim", "Write class 0x06 claim leases messages of a fifoStore or lifoStore without removing them: the class byte, the 40-byte header, the document id, the 2-byte field id, a 2-byte count (1 to 65535), then an 8-byte clock and a 16-byte nonce that the owner stamps and a client sends as zeros. The reply is the write acknowledgement plus the leased messages in elements and lease, the 16-byte lease id. A field with nothing to lease answers no elements and no lease.",
		claim, claimed)

	write("ring lease: ack", "Write class 0x07 ack removes a lease's messages for good: the class byte, the 40-byte header, the document id, the 2-byte field id, the 16-byte lease id a claim returned, then the 8-byte clock the owner stamps (zeros from a client). The reply is the write acknowledgement alone; it carries no found.",
		leaseOp(hc.OpAck), applied())

	released := applied()
	released.Found = &found
	write("ring lease: release", "Write class 0x08 release has ack's form and puts a lease's messages back in the field. The reply is the write acknowledgement plus found: true when the lease was live, false for a lease that is unknown or past its deadline, which is an answer and not an error.",
		leaseOp(hc.OpRelease), released)

	extend := leaseOp(hc.OpExtend)
	extend.Until = 30000
	extended := applied()
	extended.Found = &found
	write("ring lease: extend", "Write class 0x09 extend has ack's form plus 8 bytes: how long the lease lasts from now, in milliseconds (1000 to 3600000); the owner turns it into the deadline. The reply is release's: the write acknowledgement plus found, true when the lease was live.",
		extend, extended)

	read("ring lease: lease_get", "Read class 0x87 lease_get reads the messages a lease still holds, so a client that lost a claim's reply recovers them: the class byte, the 40-byte header, the document id, the 2-byte field id and the 16-byte lease id. The reply is found, the leased messages in elements, in claim order, and the lease id again; a lease that is unknown, acked, released or past its deadline is found false with no elements. It takes no position.",
		wire.RingRead{Class: wire.RingClassLeaseGet, FieldID: classQueueField, Lease: lease},
		wire.RingReply{Found: &found, Elements: [][]byte{message, message}, Lease: lease[:]})

	near := ringDoc("Text", "likes tea", "Vector", primitive.Binary{Data: ringVector(1, 0, 0)})
	far := ringDoc("Text", "likes coffee", "Vector", primitive.Binary{Data: ringVector(0.6, 0.8, 0)})
	scanned, skipped := int32(3), int32(1)
	read("ring store: nearest", "Read class 0x8A nearest returns the k elements of one store field closest to a query vector: the class byte, the 40-byte header, the document id, the 2-byte field id, a metric byte (0x01 cosine, 0x02 dot, 0x03 l2), k (1 to 100), a 1-byte name length and the name of the element key that holds the vector, then a 2-byte vector length and the vector, little-endian float32 values (4 to 16384 bytes). The reply is found, the elements best first, their keys (a hashStore or btreeStore) or entry ids (a heapStore), scores, one double per element, and scanned and skipped as int32: the elements scored and the elements without the vector key. It takes no position.",
		wire.RingRead{Class: wire.RingClassNearest, FieldID: classHashField, Nearest: &wire.RingNearest{Metric: wire.RingMetricCosine, K: 2, Field: "Vector", Vector: ringVector(1, 0, 0)}},
		wire.RingReply{Found: &found, Elements: [][]byte{near, far}, Keys: []string{"tea", "coffee"}, Scores: []float64{1, 0.6}, Scanned: &scanned, Skipped: &skipped})
}
