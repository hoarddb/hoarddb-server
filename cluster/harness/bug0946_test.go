package harness_test

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

const (
	oversizeDB     = "big"
	oversizeBucket = "files"
	// oversizeDocBytes is a payload over the 16 MiB a member sends in one message: a document
	// of this size cannot be forwarded to its owner or replicated to a copy (BUG-0946).
	oversizeDocBytes = 17 << 20
)

// oversizeClient drives one member's ring handler the way a client connection would.
type oversizeClient struct {
	t       *testing.T
	handler transport.RequestHandler
	header  wire.RingAdminReply
	fieldID uint16
}

// newOversizeClient describes database.bucket through node, so the client holds the header a
// RING_KEYED insert is built from (bucket id, declaration version, schema version, field ids).
func newOversizeClient(t *testing.T, c *harness.Cluster, node, database, bucket string) *oversizeClient {
	t.Helper()
	handler, err := wire.NewRingHandler(c.Node(node), batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: database, Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := handler(proofCtx(t), transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{1}, payload))
	if err != nil || frame.Opcode != transport.OpRingReply {
		t.Fatalf("describing %s.%s on %s: %v %v", database, bucket, node, frame, err)
	}
	header, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil {
		t.Fatal(err)
	}
	client := &oversizeClient{t: t, handler: handler, header: header}
	for _, field := range header.Fields {
		if field.Name == "payload" {
			client.fieldID = field.ID
		}
	}
	if client.fieldID == 0 {
		t.Fatalf("the described bucket %s.%s has no payload field: %+v", database, bucket, header.Fields)
	}
	return client
}

// ringStringValue is one BSON string as a field value: the type byte, the length, the bytes
// and the terminator, the form a RING_KEYED field carries.
func ringStringValue(text string) []byte {
	out := make([]byte, 0, len(text)+6)
	out = append(out, 0x02)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(text)+1))
	out = append(out, text...)
	return append(out, 0)
}

// insertOp is the keyed insert a client sends for document id whose payload field holds text.
func (c *oversizeClient) insertOp(id, text string) cluster.Op {
	c.t.Helper()
	encID, err := store.EncodeComponent(id)
	if err != nil {
		c.t.Fatal(err)
	}
	return cluster.Op{
		Class: cluster.OpInsert, BucketID: c.header.BucketID, DeclVersion: c.header.DeclVersion, SchemaVersionSeen: c.header.SchemaVersionSeen,
		EncID: encID, IDValue: ringStringValue(id),
		Fields: []cluster.FieldOp{{FieldID: c.fieldID, Value: ringStringValue(text)}},
	}
}

// send writes op as a RING_KEYED under request id requestID and returns the frame it answered.
func (c *oversizeClient) send(requestID [16]byte, op cluster.Op) *transport.Frame {
	c.t.Helper()
	payload, err := wire.EncodeRingKeyed(wire.RingKeyedRequest{Op: op})
	if err != nil {
		c.t.Fatal(err)
	}
	frame, err := c.handler(proofCtx(c.t), transport.NewFrameWithID(transport.OpRingKeyed, requestID, payload))
	if err != nil {
		c.t.Fatal(err)
	}
	return frame
}

// TestAnOversizeDocumentIsRefusedAtTheRingEntryWithNothingApplied (BUG-0946 part 1): a member
// sends another member at most 16 MiB in one message, while a client frame may carry a document
// of nearly 32 MiB. A document over the peer bound therefore cannot be forwarded to the member
// that owns it, and cannot be replicated: before the fix the forward failed as "could not reach
// <owner>" (the owner was up) and an owner-written document of this size marked both other
// copies suspect, because every replication send of it failed for its size. The entry must
// refuse the document before anything is applied, naming the document, the bucket, the database,
// its size, the limit and the fix.
func TestAnOversizeDocumentIsRefusedAtTheRingEntryWithNothingApplied(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, WCTimeout: 2 * time.Second})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), oversizeDB, 3); err != nil {
		t.Fatalf("creating the RF 3 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(proofCtx(t), oversizeDB, oversizeBucket, wire.Field{Name: "payload", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)

	const id = "too-big"
	owner, copies, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), oversizeDB, oversizeBucket, id)
	if err != nil {
		t.Fatalf("placing %s: %v", id, err)
	}
	if len(copies) != 3 {
		t.Fatalf("%s has %d copies (%v), and the test needs a database of three copies", id, len(copies), copies)
	}
	outsider := ""
	for _, node := range c.IDs() {
		if node != owner {
			outsider = node
			break
		}
	}
	if outsider == "" {
		t.Fatalf("no member but the owner %s", owner)
	}

	// The same document enters through a member that does not own its slot, then through the
	// owner itself: both must refuse it at the entry, before a position is taken.
	oversize := strings.Repeat("x", oversizeDocBytes)
	for attempt, node := range []string{outsider, owner} {
		client := newOversizeClient(t, c, node, oversizeDB, oversizeBucket)
		frame := client.send([16]byte{0xB9, byte(attempt + 1)}, client.insertOp(id, oversize))
		if frame.Opcode != transport.OpError {
			t.Fatalf("a %d MiB document sent through %s was answered %s, want an INVALID_ARGUMENT refusal", oversizeDocBytes>>20, node, frame.Opcode)
		}
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			t.Fatalf("decoding the refusal of %s: %v", node, err)
		}
		if refusal.Code != cluster.CodeInvalidArgument {
			t.Fatalf("a %d MiB document sent through %s was refused %s: %s", oversizeDocBytes>>20, node, refusal.Code, refusal.Message)
		}
		for _, want := range []string{id, oversizeBucket, oversizeDB, "17.00 MiB", "15.94 MiB", "Nothing was written", "your own storage", "pointer document"} {
			if !strings.Contains(refusal.Message, want) {
				t.Errorf("the refusal of %s does not name %q:\n%s", node, want, refusal.Message)
			}
		}
	}

	// Nothing was applied anywhere: not on the owner, not on a copy.
	for _, node := range c.IDs() {
		if _, found, err := c.Node(node).LocalDocument(proofCtx(t), oversizeDB, oversizeBucket, id); err != nil || found {
			t.Errorf("%s holds %s after the refusals: found %v err %v", node, id, found, err)
		}
	}

	// And no copy was marked suspect: the same slot, written small, is confirmed by both copies.
	client := newOversizeClient(t, c, owner, oversizeDB, oversizeBucket)
	frame := client.send([16]byte{0xB9, 9}, client.insertOp(id, "small"))
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("a small document written after the refusals was answered %s, want a reply", frame.Opcode)
	}
	reply, err := wire.DecodeRingReply(frame.Payload)
	if err != nil {
		t.Fatalf("decoding the reply of the small write: %v", err)
	}
	if reply.CopiesConfirmed == nil || *reply.CopiesConfirmed < 2 || reply.WriteOutcome != "applied" {
		t.Fatalf("a small write after the refusals answered %q with %v copies confirmed, want applied and at least 2: an oversize document must not mark a copy suspect",
			reply.WriteOutcome, derefInt32(reply.CopiesConfirmed))
	}
	readCtx := proofCtx(t)
	for _, node := range copies {
		c.Await("the small write reaches "+node, 10*time.Second, func() bool {
			_, found, err := c.Node(node).LocalDocument(readCtx, oversizeDB, oversizeBucket, id)
			return err == nil && found
		})
	}
}

// derefInt32 reads a reply's optional count, -1 when it is absent.
func derefInt32(count *int32) int32 {
	if count == nil {
		return -1
	}
	return *count
}

// updateOp is the update a client sends to set the payload of document id to text.
func (c *oversizeClient) updateOp(id, text string) cluster.Op {
	c.t.Helper()
	encID, err := store.EncodeComponent(id)
	if err != nil {
		c.t.Fatal(err)
	}
	return cluster.Op{
		Class: cluster.OpUpdate, BucketID: c.header.BucketID, DeclVersion: c.header.DeclVersion, SchemaVersionSeen: c.header.SchemaVersionSeen,
		EncID:  encID,
		Fields: []cluster.FieldOp{{FieldID: c.fieldID, OpCode: cluster.UpdateSet, Value: ringStringValue(text)}},
	}
}

// TestAnOversizeUpdateIsRefusedAtTheEntryWithTheDocumentUntouched (BUG-0946, review finding 1):
// the bound is on what a write carries, not only on an insert. A 17 MiB $set through a member
// that does not own the slot, and through the owner, is refused with INVALID_ARGUMENT, and a small
// update afterwards is confirmed by both other copies, so no copy turned suspect. The test does
// not read the stored value back from the copies.
func TestAnOversizeUpdateIsRefusedAtTheEntryWithTheDocumentUntouched(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, WCTimeout: 2 * time.Second})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), oversizeDB, 3); err != nil {
		t.Fatalf("creating the RF 3 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(proofCtx(t), oversizeDB, oversizeBucket, wire.Field{Name: "payload", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)

	const id = "grows"
	owner, copies, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), oversizeDB, oversizeBucket, id)
	if err != nil || len(copies) != 3 {
		t.Fatalf("placing %s: copies %v err %v", id, copies, err)
	}
	outsider := ""
	for _, node := range c.IDs() {
		if node != owner {
			outsider = node
			break
		}
	}
	seed := newOversizeClient(t, c, owner, oversizeDB, oversizeBucket)
	if frame := seed.send([16]byte{0xB9, 0x40}, seed.insertOp(id, "small")); frame.Opcode != transport.OpRingReply {
		t.Fatalf("seeding %s was answered %s", id, frame.Opcode)
	}

	oversize := strings.Repeat("x", oversizeDocBytes)
	for attempt, node := range []string{outsider, owner} {
		client := newOversizeClient(t, c, node, oversizeDB, oversizeBucket)
		frame := client.send([16]byte{0xB9, 0x41, byte(attempt)}, client.updateOp(id, oversize))
		if frame.Opcode != transport.OpError {
			t.Fatalf("a %d MiB update sent through %s was answered %s, want an INVALID_ARGUMENT refusal", oversizeDocBytes>>20, node, frame.Opcode)
		}
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			t.Fatal(err)
		}
		if refusal.Code != cluster.CodeInvalidArgument || !strings.Contains(refusal.Message, "Nothing was written") {
			t.Fatalf("the update through %s was refused %s: %s", node, refusal.Code, refusal.Message)
		}
	}

	// A small update afterwards is confirmed by both other copies: nothing turned suspect.
	client := newOversizeClient(t, c, owner, oversizeDB, oversizeBucket)
	frame := client.send([16]byte{0xB9, 0x42}, client.updateOp(id, "after"))
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("a small update after the refusals was answered %s", frame.Opcode)
	}
	reply, err := wire.DecodeRingReply(frame.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if reply.CopiesConfirmed == nil || *reply.CopiesConfirmed < 2 {
		t.Fatalf("a small update after the refusals had %v copies confirmed, want at least 2", derefInt32(reply.CopiesConfirmed))
	}
}
