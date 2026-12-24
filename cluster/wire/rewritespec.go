package wire

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// RewriteKind names one of the read-modify-writes a drop bucket or an alter bucket makes on a
// "_buckets" document. The set is closed: a kind is a byte of FORWARD_REWRITE and is never reused.
type RewriteKind uint8

// The six kinds, in the order a drop and then an alter make them.
const (
	// RewriteDropMarker writes the dropping marker on the declaration (dropRun.rewriteMarker).
	RewriteDropMarker RewriteKind = 1
	// RewriteDropReverseUpsert upserts the reverse-index document as dropping.
	RewriteDropReverseUpsert RewriteKind = 2
	// RewriteDropSwept writes the swept bitmap, field 6 of the dropping declaration.
	RewriteDropSwept RewriteKind = 3
	// RewriteDropDeclarationDelete deletes the declaration, which frees the name.
	RewriteDropDeclarationDelete RewriteKind = 4
	// RewriteDropReverseDelete deletes the reverse-index document, which frees the id.
	RewriteDropReverseDelete RewriteKind = 5
	// RewriteAlterPending writes an alter's pending table (alterRun.rewrite).
	RewriteAlterPending RewriteKind = 6
)

// known reports whether k is one of the six kinds.
func (k RewriteKind) known() bool { return k >= RewriteDropMarker && k <= RewriteAlterPending }

// RewriteSpec says which read-modify-write a WriteRequest.Rewrite is, as data: the key's owner
// builds the same closure from it (DropBucket.rewriteFor, AlterBucket.rewriteFor), so a member
// that does not own the key can send the step instead of refusing it. Every closure reads only
// what every member holds and these values; nothing in one is the sender's private state.
type RewriteSpec struct {
	// Kind is the step.
	Kind RewriteKind
	// BucketID is the id the run pinned; never 0.
	BucketID uint64
	// Name is the bucket's name.
	Name string
	// Change is the alter's change; RewriteAlterPending only.
	Change AlterChange
	// OnBuilt, when set, is called with the schema_version the pending table was built on
	// (RewriteAlterPending only): by the closure where it runs, or by the forwarder with the number
	// the owner sent back. It is not sent.
	OnBuilt func(version uint64)
}

// rewritePlaceholder is what a step of kind puts in Op.Fields before its rewrite runs. The owner's
// admission reads the field ids (Writer.admission) and the rewrite then replaces them, so they
// carry nothing a document keeps: the run builds its request from this, and the owner of a forwarded step
// refuses a frame whose fields are not exactly this. RewriteDropSwept is the one kind whose
// value travels: field 6 holds the caller's bitmap, which only the caller knows.
func rewritePlaceholder(kind RewriteKind) []cluster.FieldOp {
	switch kind {
	case RewriteDropMarker:
		return []cluster.FieldOp{
			{FieldID: declFieldVersion, OpCode: cluster.UpdateSet}, {FieldID: createFieldState, OpCode: cluster.UpdateSet},
			{FieldID: declFieldFields, OpCode: cluster.UpdateSet}, {FieldID: declFieldPending, OpCode: cluster.UpdateUnset},
			{FieldID: declFieldAggregates, OpCode: cluster.UpdateUnset},
		}
	case RewriteDropReverseUpsert:
		// An upsert's field must carry a value to be encoded, so these are empty strings; the owner
		// writes the state and the name it builds from the spec, never these.
		return []cluster.FieldOp{{FieldID: createFieldState, Value: stringValue("")}, {FieldID: createFieldName, Value: stringValue("")}}
	case RewriteDropSwept:
		return []cluster.FieldOp{{FieldID: declFieldSwept, OpCode: cluster.UpdateSet}}
	case RewriteAlterPending:
		// Field 12 is pruned only when a fold drops a store field's set; the owner decides in the
		// rewrite, and the placeholder names it so the write's class admits it either way.
		return []cluster.FieldOp{
			{FieldID: declFieldVersion, OpCode: cluster.UpdateSet}, {FieldID: declFieldFields, OpCode: cluster.UpdateSet},
			{FieldID: declFieldPending, OpCode: cluster.UpdateSet}, {FieldID: declFieldAggregates, OpCode: cluster.UpdateSet},
		}
	}
	return nil
}

// rewriteOp is the operation the step of spec sends, with the schema_version the sender has seen:
// the class and the key of its kind (the declaration, keyed by the name, or the reverse-index
// document, keyed by the id) and the kind's placeholder. The run builds its request from it and
// the owner of a forwarded step checks the frame against it, so the two cannot drift apart.
func rewriteOp(spec RewriteSpec, seen int64) (cluster.Op, error) {
	op := cluster.Op{BucketID: store.BucketsBucketID, SchemaVersionSeen: seen, Fields: rewritePlaceholder(spec.Kind)}
	var key any = spec.Name
	switch spec.Kind {
	case RewriteDropMarker, RewriteDropSwept, RewriteAlterPending:
		op.Class = cluster.OpUpdate
	case RewriteDropReverseUpsert:
		op.Class, op.IDValue, key = cluster.OpUpsert, bucketIDValue(spec.BucketID), idBytes(spec.BucketID)
	case RewriteDropDeclarationDelete:
		op.Class = cluster.OpDelete
	case RewriteDropReverseDelete:
		op.Class, key = cluster.OpDelete, idBytes(spec.BucketID)
	default:
		return cluster.Op{}, peerRefusal("rewrite kind %d is not one of the six (1 to 6)", spec.Kind)
	}
	encID, err := store.EncodeComponent(key)
	if err != nil {
		return cluster.Op{}, peerRefusal("encoding the key of bucket %q (%016x) for rewrite kind %d: %v", spec.Name, spec.BucketID, spec.Kind, err)
	}
	op.EncID = encID
	return op, nil
}

// sweptValueBytes is the stored form of the swept bitmap: a binary's tag, its 4-byte little-endian
// length and its subtype, then store.SweptBytes bytes.
const sweptValueBytes = 6 + store.SweptBytes

// checkRewriteFrame refuses a forwarded step whose frame is not the one its spec sends: the
// operation on the system bucket, of the kind's class, on the kind's key, with exactly the kind's
// placeholder, in the slot that key places at in database dbName. The owner runs the guard it
// builds from the spec against whatever the frame names, so a frame that names another document
// would have the right guard run over the wrong key. The swept bitmap is the one value taken from
// the frame, and it must be a bitmap of every slot.
func checkRewriteFrame(dbName string, slot uint16, req WriteRequest) error {
	spec := *req.RewriteSpec
	want, err := rewriteOp(spec, req.Op.SchemaVersionSeen)
	if err != nil {
		return err
	}
	got := req.Op
	switch {
	case got.BucketID != want.BucketID:
		return peerRefusal("FORWARD_REWRITE of kind %d is on bucket %016x, not the system bucket", spec.Kind, got.BucketID)
	case got.Class != want.Class:
		return peerRefusal("FORWARD_REWRITE of kind %d carries an operation of class %d, and the kind's is %d", spec.Kind, got.Class, want.Class)
	case !bytes.Equal(got.EncID, want.EncID):
		return peerRefusal("FORWARD_REWRITE of kind %d for bucket %q (%016x) is keyed %x, and the kind's key is %x", spec.Kind, spec.Name, spec.BucketID, got.EncID, want.EncID)
	case !bytes.Equal(got.IDValue, want.IDValue):
		return peerRefusal("FORWARD_REWRITE of kind %d for bucket %016x carries the id value %x, and the kind's is %x", spec.Kind, spec.BucketID, got.IDValue, want.IDValue)
	}
	if placed := storage.SlotOf(storage.PlacementKey(dbName, systemBucketName, want.EncID)); slot != placed {
		return peerRefusal("FORWARD_REWRITE of kind %d for bucket %q of database %q names slot %d, and its key places at slot %d", spec.Kind, spec.Name, dbName, slot, placed)
	}
	sent := slices.Clone(got.Fields)
	if spec.Kind == RewriteDropSwept && len(sent) == 1 {
		bitmap := sent[0].Value
		if len(bitmap) != sweptValueBytes || bitmap[0] != 0x05 || binary.LittleEndian.Uint32(bitmap[1:5]) != store.SweptBytes || bitmap[5] != 0 {
			return peerRefusal("FORWARD_REWRITE of kind 3 carries a swept bitmap of %d stored bytes, and a bitmap is a binary of exactly %d bytes", len(bitmap), store.SweptBytes)
		}
		sent[0].Value = nil
	}
	if !slices.EqualFunc(sent, want.Fields, func(a, b cluster.FieldOp) bool {
		return a.FieldID == b.FieldID && a.OpCode == b.OpCode && a.Verb == b.Verb && bytes.Equal(a.Value, b.Value)
	}) {
		return peerRefusal("FORWARD_REWRITE of kind %d carries fields that are not the kind's placeholder (%d fields, want %d): the owner builds what the step writes", spec.Kind, len(got.Fields), len(want.Fields))
	}
	return nil
}
