package main

import (
	"bytes"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// formVectors are the rows that give every form of the wire a vector a driver can replay
// (ring-py-node-drivers-design.md section 2, slice X1): the update operator codes, the trailer's
// guard bit and return modes, the declared scalar type words in an insert, the two id forms a
// strict decoder must take, the nearest metrics, the four admin listings no earlier row sent,
// the reply members no accepted row carried, and one refusal per ring code. They are appended
// last, so the request ids of every earlier vector stay what they were.
//
// A row here is an exchange the server's own encoders write and its own decoders read back, so
// the form is checked on both sides before it is frozen. Nothing re-runs a server: a ring row has
// never needed one, because the payloads are built in process.

// valueOf is a field value as an operation carries it: the BSON type byte, then the value's bytes.
func (b *ringBuilder) valueOf(value any) []byte {
	typ, raw, err := bson.MarshalValue(value)
	if err != nil {
		b.fail("marshalling a field value: %v", err)
		return nil
	}
	return append([]byte{byte(typ)}, raw...)
}

func (b *ringBuilder) formVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	b.operatorVectors(stamp, encID)
	b.typedValueVectors(stamp)
	b.idLimitVectors(stamp)
	b.metricVectors(stamp, encID)
	b.listingVectors()
	b.replyMemberVectors(stamp, encID)
	b.codeVectors(encID)
}

// operatorVectors carry the update operator codes and the trailer's return mode that no earlier row
// sent: one update with a field per code, and one update guarded by sixteen terms that asks for the
// document as it was, which is the largest guard a body may carry.
func (b *ringBuilder) operatorVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	header := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98230}
	applied := func() wire.RingReply {
		position.Seq++
		at := position
		return wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &at}
	}

	mixed := header
	mixed.Class = hc.OpUpdate
	mixed.Fields = []hc.FieldOp{
		// An unset names the field and carries nothing, so its value length is zero.
		{FieldID: 2, OpCode: hc.UpdateUnset},
		{FieldID: 3, OpCode: hc.UpdateInc, Value: b.valueOf(int32(2))},
		{FieldID: 4, OpCode: hc.UpdateMul, Value: b.valueOf(int32(3))},
		{FieldID: 5, OpCode: hc.UpdatePush, Value: b.valueOf(bson.A{"c"})},
		{FieldID: 6, OpCode: hc.UpdateAddToSet, Value: b.valueOf(bson.A{"d"})},
		{FieldID: 7, OpCode: hc.UpdateMin, Value: b.valueOf(int32(1))},
		{FieldID: 8, OpCode: hc.UpdateMax, Value: b.valueOf(int32(9))},
		// A rename names the target field by id, so its value is those two bytes and no type byte.
		{FieldID: 9, OpCode: hc.UpdateRenameTo, Value: []byte{0x00, 0x0a}},
		{FieldID: 10, OpCode: hc.UpdateSet, Value: b.valueOf("shipped")},
	}
	b.exchange("ring update: every operator code", "An update's field entry is the operator code, the 2-byte field id, a 4-byte value length and the value, one entry per field id in request order. The codes are 0x01 set (a typed value), 0x02 unset (it names the field and carries nothing, so its length is zero), 0x03 inc, 0x04 mul, 0x05 push and 0x06 add to set (an array), 0x07 min and 0x08 max, and 0x09 rename, whose value is the 2-byte target field id and no type byte. The reply is the ordinary write acknowledgement.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: mixed})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(applied()))))

	long := header
	long.Class, long.Return = hc.OpUpdate, hc.ReturnBefore
	long.Fields = []hc.FieldOp{{FieldID: 2, OpCode: hc.UpdateSet, Value: ringStringValue("shipped")}}
	for id := uint16(2); id < 2+hc.MaxGuardTerms; id++ {
		long.Guard = append(long.Guard, hc.GuardTerm{FieldID: id, Value: ringStringValue("processing")})
	}
	before := applied()
	before.Document = ringDoc("_id_", "ada", "Name", "processing")
	b.exchange("ring update: a guard of sixteen terms, return before", "A guard holds 1 to 16 equalities on fields 2 and up in ascending order, each a 2-byte field id, a 4-byte value length and the typed value. Bits 1 and 2 of the trailer hold the return mode: 1 after, 2 before. return before answers the document as it was before the update, _id_ first; the guard rides the client body only and a record body carries the return alone.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: long})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(before))))
}

// typedValueVectors are the two inserts that write every declared scalar type word: the server keeps
// the sender's width for one declared word, so a driver's choice of width is proven here, not by a
// reply.
func (b *ringBuilder) typedValueVectors(stamp func(wire.RingReply) wire.RingReply) {
	encID, err := store.EncodeComponent("ada")
	if err != nil {
		b.err = err
		return
	}
	decimal, err := primitive.ParseDecimal128("1.25")
	if err != nil {
		b.err = err
		return
	}
	objectID, err := primitive.ObjectIDFromHex("639f0e1d2c3b4a5968778695")
	if err != nil {
		b.err = err
		return
	}
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	header := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, Class: hc.OpInsert, EncID: encID, IDValue: ringStringValue("ada")}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98240}
	applied := func() wire.RingReply {
		position.Seq++
		at := position
		return wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &at, ID: ringReplyID("ada")}
	}

	widths := header
	widths.Fields = []hc.FieldOp{
		{FieldID: 2, Value: ringStringValue("Ada")},
		{FieldID: 3, Value: b.valueOf(int32(36))},
		{FieldID: 4, Value: b.valueOf(int64(3000000000))},
		{FieldID: 5, Value: b.valueOf(1.5)},
		{FieldID: 6, Value: b.valueOf(decimal)},
		{FieldID: 7, Value: b.valueOf(true)},
		{FieldID: 8, Value: b.valueOf(primitive.DateTime(1762344000000))},
		{FieldID: 9, Value: b.valueOf(primitive.Timestamp{T: 1762344000, I: 7})},
		{FieldID: 10, Value: b.valueOf(bson.D{{Key: "Name", Value: "Ada"}})},
		{FieldID: 11, Value: b.valueOf(bson.A{"Ada", "Grace"})},
		{FieldID: 12, Value: b.valueOf(primitive.Regex{Pattern: "^a", Options: "i"})},
		{FieldID: 13, Value: b.valueOf(primitive.Null{})},
		{FieldID: 14, Value: b.valueOf(objectID)},
	}
	b.exchange("ring keyed: an insert of every declared width", "A field value is its BSON type byte then the value's bytes, and the server stores the width it is sent: int32 for a word that fits, int64 for a whole value past int32 (3e9 here), double, decimal128, bool, datetime, timestamp, an embedded document, an array, a regex, null and an object id. The declared word and the value together choose the width (design section 2a), so a driver tests its choice against these bytes.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: widths})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(applied()))))

	binaryFields := header
	binaryFields.Fields = []hc.FieldOp{
		{FieldID: 2, Value: b.valueOf(primitive.Binary{Data: []byte{1, 2, 3}})},
		{FieldID: 3, Value: b.valueOf(primitive.Binary{Subtype: 0x04, Data: bytes.Repeat([]byte{0x3f}, 16)})},
	}
	b.exchange("ring keyed: an insert of a binary and a uuid", "A binary is BSON binary with subtype 0 unless the driver is given one; a uuid is subtype 4. Both are one type byte, so a driver that writes a uuid as a plain binary writes another value.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: binaryFields})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(applied()))))
}

// idLimitVectors are the two id forms a strict decoder must take: a document id whose value holds a
// zero byte, which the encID escapes, and one whose encID is exactly the cap of 1024 bytes.
func (b *ringBuilder) idLimitVectors(stamp func(wire.RingReply) wire.RingReply) {
	zero := []byte{0x00}
	zeroEncID, err := store.EncodeComponent(zero)
	if err != nil {
		b.err = err
		return
	}
	atCap := append(bytes.Repeat([]byte{0x00}, 510), 0x2a)
	capEncID, err := store.EncodeComponent(atCap)
	if err != nil {
		b.err = err
		return
	}
	if len(capEncID) != wire.MaxEncodedID {
		b.fail("the id built for the cap encodes to %d bytes and the cap is %d", len(capEncID), wire.MaxEncodedID)
		return
	}
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98250}
	insert := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, Class: hc.OpInsert, EncID: zeroEncID,
		IDValue: b.valueOf(primitive.Binary{Data: zero}), Fields: []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}}
	b.exchange("ring keyed: a document id with a zero byte", "The client sends the id twice: IDValue is the id as a typed BSON value, and the 20-byte prologue's header carries the encID, which is the same value in the store's key encoding. A binary id holds a zero byte, so the encID writes it as 0x00 0xFF and ends the component with 0x00 0x00; a driver reads the id back from IDValue and never from the encoding.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: insert})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a",
			Position: &position, ID: bson.RawValue{Type: 0x05, Value: b.valueOf(primitive.Binary{Data: zero})[1:]}}))))

	found := false
	b.exchange("ring keyed: a document id at the 1024-byte cap", "An encID is 1 to 1024 bytes: this one is 510 zero bytes and one more, escaped, which fills the cap exactly. A driver must frame it rather than assume a shorter id.",
		transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue,
			Read: &wire.RingRead{Class: wire.RingClassGet, BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: capEncID}})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{Found: &found}))))
}

// metricVectors are the two nearest metrics no earlier row carried.
func (b *ringBuilder) metricVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	scanned := int32(2)
	skipped := int32(0)
	nearest := func(metric byte, name, notes string, scores []float64) {
		b.exchange(name, notes, transport.OpRingKeyed, nil, b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{
			Prologue: wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000},
			Read: &wire.RingRead{Class: wire.RingClassNearest, BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID,
				FieldID: classHashField, Nearest: &wire.RingNearest{Metric: metric, K: 2, Field: "Vector", Vector: ringVector(1, 0.5, 0)}}})),
			ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{Elements: [][]byte{ringDoc("Text", "likes tea"), ringDoc("Text", "likes coffee")},
				Keys: []string{"tea", "coffee"}, Scores: scores, Scanned: &scanned, Skipped: &skipped}))))
	}
	nearest(wire.RingMetricDot, "ring store: nearest by dot product", "Metric 0x02 is the dot product: the score is the sum of the products, higher is closer, and the vector need not be normalized. Scores are doubles, one per element, best first.",
		[]float64{2.5, 1.25})
	nearest(wire.RingMetricL2, "ring store: nearest by L2 distance", "Metric 0x03 is the squared L2 distance: the score is the sum of the squared differences, lower is closer, and it is the one metric where the lowest score wins.",
		[]float64{0.25, 1.25})
}

// listingVectors are the four admin commands no earlier row sent: the three listings and describe_node.
func (b *ringBuilder) listingVectors() {
	fields, replyFields := ringFieldTable["admin"], ringFieldTable["admin reply"]
	showBuckets := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminShowBuckets, Database: "app", Limit: ptrInt32(2)}))
	b.exchange("ring admin: show buckets", "show_buckets takes database and optionally limit and cursor, and answers one page in database then name order: buckets, each {name, bucket_id, state}, then more and cursor. A page that is not the last writes the last name it sent as the cursor, and the next request sends it back unchanged.",
		transport.OpRingAdmin, fields, showBuckets, replyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminShowBuckets,
			Buckets: []wire.RingAdminListed{{Name: "User", BucketID: classBucketID, State: "active"}, {Name: "Order", BucketID: 0x1f4a2c9b7de30016, State: "active"}},
			More:    true, Cursor: []byte("Order")})))
	showDatabases := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminShowDatabases}))
	b.exchange("ring admin: show databases", "show_databases takes limit and cursor, never a database, and answers the databases the session may see: databases, each {name, id, rf}, then more and cursor, which is the last name of a page that is not the last.",
		transport.OpRingAdmin, fields, showDatabases, replyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminShowDatabases,
			Databases: []wire.RingAdminDatabase{{Name: "app", DatabaseID: 1, RF: 2}, {Name: "logs", DatabaseID: 2, RF: 1}},
			More:      true, Cursor: []byte("logs")})))
	describeDatabase := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeDatabase, Database: "app"}))
	b.exchange("ring admin: describe a database", "describe_database takes database and optionally limit and cursor, and answers name, database_id, rf and storage, then one page of its buckets as show_buckets lists them. memory_bytes and memory_cap_bytes are written for a memory database only.",
		transport.OpRingAdmin, fields, describeDatabase, replyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeDatabase,
			Name: "app", DatabaseID: 1, RF: 2, Storage: wire.AdminStorageDisk,
			Buckets: []wire.RingAdminListed{{Name: "User", BucketID: classBucketID, State: "active"}}})))
	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	b.exchange("ring admin: describe the node that answers", "describe_node takes nothing but cmd and answers the node's own facts: node_id, version, uptime_ms, member_state, members, voters, epoch, leader, default_rf, serving, then the optional state_range and refused_peers, and host, which is absent when the server cannot read the machine. A witness answers serving no_quorum and is never a data node.",
		transport.OpRingAdmin, fields, describeNode, replyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode,
			Node: &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 86400000, MemberState: "active", Members: 3, Voters: 3,
				Epoch: 4, Leader: "node-a", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-1", ClusterVersion: 1,
				Host: &wire.RingAdminHost{CPUs: 4, HostCPUs: 8, Load: &wire.RingAdminLoad{One: 0.5, Five: 0.4, Fifteen: 0.3},
					MemUsed: 1 << 30, MemTotal: 8 << 30, MemSource: "host", Process: &wire.RingAdminProcess{Used: 256 << 20, Limit: 4 << 30}}}})))
}

// replyMemberVectors are the reply forms no accepted row carried: a deduped retry with and without the
// recorded document, and an expanded page whose where left far documents out.
func (b *ringBuilder) replyMemberVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98260}
	insert := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, Class: hc.OpInsert, EncID: encID, IDValue: ringStringValue("ada"),
		Fields: []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}}
	request := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: insert}))
	b.exchange("ring keyed: a deduped retry answers with the document", "A retry under a request id the dedupe window still holds is answered deduped true with the same reply, including the document a return asked for: nothing was written twice, and a driver must not read deduped as a failure.",
		transport.OpRingKeyed, nil, request, ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies,
			ServedBy: "node-a", Position: &position, ID: ringReplyID("ada"), Deduped: true, Document: ringDoc("_id_", "ada", "Name", "Ada")}))))
	b.exchange("ring keyed: a deduped retry whose document was too large to keep", "A recorded document over the dedupe entry's 1024 bytes is not kept, so the retry answers deduped true with document_truncated true and no document: the write was applied once, and the caller reads the document with a get.",
		transport.OpRingKeyed, nil, request, ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies,
			ServedBy: "node-a", Position: &position, ID: ringReplyID("ada"), Deduped: true, DocumentTruncated: true}))))

	expanded := b.must(bson.Marshal(bson.D{{Key: "Author", Value: bson.D{{Key: "expanded", Value: true}, {Key: "doc", Value: bson.D{{Key: "_id_", Value: "ada"}}}}}}))
	filtered := int32(2)
	entries := hc.AppendEntry(nil, hc.ListEntry{Slot: 5737, EncID: encID, Body: ringDoc("_id_", "m1", "Author", "ada")})
	list := b.must(wire.EncodeRingList(wire.RingListRequest{Database: "app", Bucket: "Message",
		Options: wire.RingReadOptions{Expand: []wire.RingExpandSpec{{Field: "Author", Where: []byte(ringDoc("Active", true))}}}}))
	b.exchange("ring list: an expand whose where filtered far documents", "expand_filtered is how many far documents a where excluded, written only when an expansion carried a where (a present zero is written then too). expanded still has one entry per row, so a driver pairs them by position and reads the count as what it did not see.",
		transport.OpRingList, ringFieldTable["list"], list, ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{Entries: entries,
			Expanded: [][]byte{expanded}, ExpandFiltered: &filtered, Served: "owner"}))))
}

// codeVectors are one refusal each for the twenty ring codes no row carried, so a driver's error class
// for every code is tested by bytes. The details four of them carry are the four shapes no row carried
// either.
func (b *ringBuilder) codeVectors(encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	header := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID}
	listFields := ringFieldTable["list"]
	adminFields := ringFieldTable["admin"]
	list := b.must(wire.EncodeRingList(wire.RingListRequest{Database: "app", Bucket: "User"}))
	get := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue,
		Read: &wire.RingRead{Class: wire.RingClassGet, BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID}}))
	insert := header
	insert.Class, insert.IDValue, insert.Fields = hc.OpInsert, ringStringValue("ada"), []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}
	write := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: insert}))
	createBucket := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateBucket, Database: "app", Name: "User",
		Fields: []wire.RingAdminField{{Name: "Name", Type: "string"}}}))
	replace := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b2.example:4433"}))
	join := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminJoin, NodeID: "node-d", DataAddr: "node-d.example:4433"}))
	claim := header
	claim.Class, claim.Fields, claim.Count = hc.OpClaim, []hc.FieldOp{{FieldID: 5}}, 1
	claimRequest := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: claim}))

	b.refused("ring keyed: an insert of a document that exists", "DOCUMENT_EXISTS (0x12, exit 2): insert never replaces, and the text names upsert.",
		transport.OpRingKeyed, nil, write, wire.RingError{Code: hc.CodeDocumentExists,
			Message: hc.CodeDocumentExists.Text(hc.CondDocumentExists, map[string]string{"id": "ada", "db": "app", "bucket": "User"})}, "upsert")
	b.refused("ring keyed: a read the owner did not answer", "OWNER_DOWN (0x15, exit 8) carries the detail {owner, missing_slots}: the nodes that own the slots a call must read did not answer, and a partial answer would look complete. The client retries or starts a replacement.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeOwnerDown,
			Message: hc.CodeOwnerDown.Text(hc.CondOwnerDown, map[string]string{"op": "get", "db": "app", "bucket": "User", "owner": "node-b", "n": "3"}),
			Detail:  &hc.Detail{Owner: "node-b", MissingSlots: 3}}, "node-b")
	b.refused("ring keyed: a node that cannot see a majority", "NO_QUORUM (0x16, exit 8) carries the detail {voters, answered}: the node refuses reads and writes rather than answer from a copy that may be behind. The client waits for a majority.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeNoQuorum,
			Message: hc.CodeNoQuorum.Text(hc.CondNoQuorum, map[string]string{"v": "3", "age": "412 ms ago, and the bound is 300 ms"}),
			Detail:  &hc.Detail{Voters: 3, Answered: 1}}, "majority")
	b.refused("ring admin: a replication factor the cluster cannot hold", "RF_UNSUPPORTED (0x17, exit 2) carries the detail {rf, voters, data_members}: the database was not created, and the text names the node that must join first.",
		transport.OpRingAdmin, adminFields, createBucket, wire.RingError{Code: hc.CodeRFUnsupported,
			Message: hc.CodeRFUnsupported.Text(hc.CondRFUnsupported, map[string]string{"rf": "3", "v": "2", "d": "2", "db": "app", "n": "3"}),
			Detail:  &hc.Detail{Rf: 3, Voters: 2, DataMembers: 2}}, "replication factor")
	b.refused("ring keyed: a claim on a node whose lease lapsed", "LEASE_LAPSED (0x18, exit 8) carries the detail {node, lapsed_ms, step_down_ms}: the node stopped serving because it could not renew its lease, and the cluster elects another owner.",
		transport.OpRingKeyed, nil, claimRequest, wire.RingError{Code: hc.CodeLeaseLapsed,
			Message: hc.CodeLeaseLapsed.Text(hc.CondLeaseLapsed, map[string]string{"node": "node-b", "lapsed_ms": "4500", "step_down_ms": "3000"}),
			Detail:  &hc.Detail{Node: "node-b", LapsedMs: 4500}}, "node-b")
	b.refused("ring keyed: a frame from an epoch this node has fenced off", "EPOCH_FENCED (0x19, exit 0) is node to node: a frame carries an epoch below the one this node has applied, and the reply says which. No client acts on it, and a driver still maps the code to its own class.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeEpochFenced,
			Message: hc.CodeEpochFenced.Text(hc.CondEpochFenced, map[string]string{"kind": "append", "node": "node-b", "e": "4", "e_seen": "3"})}, "epoch")
	b.refused("ring keyed: a position that skips a sequence number", "SEQ_GAP (0x1A, exit 0) is node to node: a copy was offered a position it does not follow, names the one it holds and the range it is missing, and catches up.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeSeqGap,
			Message: hc.CodeSeqGap.Text(hc.CondSeqGap, map[string]string{"e": "4", "n": "7", "slot": "5737", "db": "app", "node": "node-b", "m": "5", "next": "6", "last": "7"})}, "missing")
	b.refused("ring keyed: a log that no longer reaches the copy", "LOG_BELOW_HORIZON (0x1B, exit 8): the record a copy needs is older than the log keeps, so the copy stays behind until the slot is seeded again.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeLogBelowHorizon,
			Message: hc.CodeLogBelowHorizon.Text(hc.CondLogBelowHorizon, map[string]string{"node": "node-b", "slot": "5737", "db": "app",
				"need_pos": "4:900", "oldest_pos": "4:1000", "seconds": "600", "bytes": "268435456"})}, "re-seeded")
	b.refused("ring admin: a command built on a state the cluster has left", "STATE_MOVED (0x1C, exit 8): the command was built on a state sequence the cluster has moved past, nothing was changed, and the same command is built again from the new state.",
		transport.OpRingAdmin, adminFields, createBucket, wire.RingError{Code: hc.CodeStateMoved,
			Message: hc.CodeStateMoved.Text(hc.CondStateMoved, map[string]string{"n": "10", "m": "9"})}, "state_seq")
	b.refused("ring admin: a replacement of a node that is still up", "CONFLICT (0x1D, exit 8): a replacement cannot take the identity of a member that is still writing, because both would own its slots.",
		transport.OpRingAdmin, adminFields, replace, wire.RingError{Code: hc.CodeConflict,
			Message: hc.CodeConflict.Text(hc.CondConflict, map[string]string{"node": "node-b", "state": "active", "e": "4"})}, "node-b")
	b.refused("ring admin: a node of another cluster", "CLUSTER_MISMATCH (0x1E, exit 2): the joining node holds state of a different cluster, and the text names the join that discards it.",
		transport.OpRingAdmin, adminFields, join, wire.RingError{Code: hc.CodeClusterMismatch,
			Message: hc.CodeClusterMismatch.Text(hc.CondClusterMismatch, map[string]string{"node": "node-d", "node_cluster": "a1b2c3d4", "this_cluster": "9f8e7d6c", "seed_addr": "node-a.example:4433"})}, "join")
	b.refused("ring keyed: a write sent to a witness", "NOT_A_DATA_NODE (0x1F, exit 2): a witness holds the state and a vote and no documents, so a document write sent to it is refused and the text names a data node.",
		transport.OpRingKeyed, nil, write, wire.RingError{Code: hc.CodeNotADataNode,
			Message: hc.CodeNotADataNode.Text(hc.CondNotADataNode, map[string]string{"node": "node-w"})}, "witness")
	b.refused("ring keyed: a read of a bucket being dropped", "BUCKET_DROPPING (0x21, exit 8): a dropping bucket accepts no reads or writes, the detail-free text names the sweep that has to finish, and the name is free when it does.",
		transport.OpRingList, listFields, list, wire.RingError{Code: hc.CodeBucketDropping,
			Message: hc.CodeBucketDropping.Text(hc.CondBucketDropping, map[string]string{"bucket": "User", "db": "app"})}, "being dropped")
	b.refused("ring keyed: a declaration that cannot be read", "DECL_UNAVAILABLE (0x22, exit 8): the node that holds the declaration did not answer and this node holds no cached copy, so nothing can be checked and nothing was written.",
		transport.OpRingKeyed, nil, write, wire.RingError{Code: hc.CodeDeclUnavailable,
			Message: hc.CodeDeclUnavailable.Text(hc.CondDeclUnavailable, map[string]string{"bucket": "User", "db": "app"})}, "declaration")
	b.refused("ring admin: a bucket that already exists", "BUCKET_EXISTS (0x23, exit 2): create_bucket never re-declares, and the text names the id and the state the name already holds.",
		transport.OpRingAdmin, adminFields, createBucket, wire.RingError{Code: hc.CodeBucketExists,
			Message: hc.CodeBucketExists.Text(hc.CondBucketExists, map[string]string{"bucket": "User", "db": "app", "id16": "1f4a2c9b7de30015", "state": "active"})}, "already exists")
	b.refused("ring admin: a bucket name a system bucket holds", "RESERVED_NAME (0x24, exit 2): a name beginning with an underscore belongs to the system, so the create names the rule and a name that works.",
		transport.OpRingAdmin, adminFields, b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateBucket, Database: "app", Name: "_buckets",
			Fields: []wire.RingAdminField{{Name: "Name", Type: "string"}}})), wire.RingError{Code: hc.CodeReservedName,
			Message: hc.CodeReservedName.Text(hc.CondReservedName, map[string]string{"name": "_buckets", "db": "app"})}, "reserved")
	b.refused("ring admin: a bucket id that could not be claimed", "BUCKET_ID_COLLISION (0x25, exit 8): every draw of a free bucket id collided, nothing was created, and the text says a retry draws fresh ids.",
		transport.OpRingAdmin, adminFields, createBucket, wire.RingError{Code: hc.CodeBucketIDCollision,
			Message: hc.CodeBucketIDCollision.Text(hc.CondBucketIDCollision, map[string]string{"bucket": "User", "db": "app"})}, "bucket id")
	b.refused("ring admin: a replacement of a node that still holds its documents", "REPLACE_TARGET_HAS_DATA (0x27, exit 8): the node being replaced holds cluster state, so it did not lose its data; nothing is changed, and the text says to restart it as it is, because replace-node is for a node started again on an empty ring directory.",
		transport.OpRingAdmin, adminFields, replace, wire.RingError{Code: hc.CodeReplaceTargetHasData,
			Message: hc.CodeReplaceTargetHasData.Text(hc.CondReplaceTargetHasData, map[string]string{"node": "node-b", "n": "1048576"})}, "empty ring directory")
	b.refused("ring keyed: an insert whose id could not be minted", "MINT_FAILED (0x28, exit 8): the insert carried no id and the owner could not mint one, nothing was written, and the text names the id the caller can supply.",
		transport.OpRingKeyed, nil, write, wire.RingError{Code: hc.CodeMintFailed,
			Message: hc.CodeMintFailed.Text(hc.CondMintFailed, map[string]string{"reason": "the random source did not answer"})}, "_id_")
	b.refused("ring keyed: a stored key that does not decode", "CORRUPT_KEY (0x29, exit 2): the store holds a key whose id component does not decode, so the node refuses rather than guess, and the text says the node's store is damaged and nothing was changed.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeCorruptKey,
			Message: hc.CodeCorruptKey.Text(hc.CondCorruptKey, map[string]string{"bucket_id": "1f4a2c9b7de30015", "tag": "7F", "offset": "3", "data_dir": "/var/lib/hoarddb"})}, "damaged")
}
