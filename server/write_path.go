package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ids"
	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The replicated write path.
//
//	A client mutation is handled by whichever node it lands on ("the
//	coordinator"). The coordinator forwards it to the bucket's owner if it is
//	not itself the owner. The owner appends the entry to its WAL, applies it
//	locally, ships it to the remaining replicas, and only then answers the
//	client according to the write concern.
//
// Nothing here acknowledges a write that the required number of replicas did
// not confirm. That is the whole point of the rewrite: the previous code path
// marked entries as acknowledged on the leader without sending them anywhere.

var (
	// ErrForwardLost means a request forwarded to the bucket's owner got no
	// answer: a write may have applied it, while a read stored nothing. The
	// client is told the outcome is unknown for a write and that nothing
	// changed for a read.
	ErrForwardLost = errors.New("the owner's answer to a forwarded request was lost")
)

// replicationRequired reports whether an opcode changes stored state and must
// therefore be placed on the replica set rather than served locally.
//
// This is deliberately keyed off Opcode.IsReadOnly() rather than a "which
// opcodes are writes" list, because the read-only list is short and closed;
// anything not on it (including OpPut/OpBatchPut and the upsert opcodes, which
// are data writes) is routed as a replicated write.
func replicationRequired(op transport.Opcode) bool {
	switch op {
	case transport.OpAuth, transport.OpAuthChallenge, transport.OpAuthProof, transport.OpAuthOK, transport.OpAuthFail,
		transport.OpPong, transport.OpError,
		transport.OpStreamOpen, transport.OpStreamData, transport.OpStreamEnd, transport.OpStreamAck,
		// Dump opcodes are already read-only (IsReadOnly), so they take this
		// path regardless; restore opcodes are writes but must NOT travel as
		// a ReplEntry — a restore applies each document through the ordinary
		// per-document write path (server.InsertCtx etc.), so replaying the
		// whole restore frame as one WAL entry would double-apply it. Both
		// sets are exempted here so every one of the six is routed like a
		// bucket-scoped read (serveRead, forwarding to Cluster.Owner), which
		// is what makes "every chunk of one bucket served by the same node"
		// (dump-restore-spec.md §10.1) fall out of the existing routing
		// instead of needing new code in handleClientFrame.
		transport.OpDumpStart, transport.OpDumpChunk, transport.OpDumpDone,
		transport.OpRestoreStart, transport.OpRestoreChunk, transport.OpRestoreDone:
		return false
	}
	return !op.IsReadOnly()
}

// typeLimitDeferredCtxKey carries NewHandler's mark that it could not resolve
// a client put's bucket type, so the owner must apply the bucket's real size
// limit (BUG-0582). It lives in the context between the door and the entry
// build; the entry carries it to the owner.
type typeLimitDeferredCtxKey struct{}

// withTypeLimitDeferred marks a request whose put the door could not hold to
// its bucket's real limit.
func withTypeLimitDeferred(ctx context.Context) context.Context {
	return context.WithValue(ctx, typeLimitDeferredCtxKey{}, true)
}

// isPeekOpcode reports whether op reads the element a queue's next pop takes.
func isPeekOpcode(op transport.Opcode) bool {
	switch op {
	case transport.OpFIFOPeek, transport.OpLIFOPeek, transport.OpFieldPeek, transport.OpDeadList:
		return true
	default:
		return false
	}
}

// answerHoldsPoppedEntry reports whether an answer of opcode answerOp to a
// request of opcode op holds the entries the write took: a pop's or a
// claim's, not an error frame, and found. A claim answers found only when it
// took an entry, so one that only returned or dead-lettered keeps the error
// any other write gets.
func answerHoldsPoppedEntry(op, answerOp transport.Opcode, payload []byte) bool {
	if !answersWithTakenEntries(op) || answerOp == transport.OpError {
		return false
	}
	found, _ := bson.Raw(payload).Lookup("found").BooleanOK()
	return found
}

// restampedAnswer is a response payload with the members stamps names
// replaced by stamps, appended after the members it keeps.
func restampedAnswer(payload []byte, stamps bson.D) ([]byte, error) {
	var document bson.D
	if err := bson.Unmarshal(payload, &document); err != nil {
		return nil, fmt.Errorf("decoding the answer: %w", err)
	}
	replaced := make(map[string]bool, len(stamps))
	for _, stamp := range stamps {
		replaced[stamp.Key] = true
	}
	restamped := make(bson.D, 0, len(document)+len(stamps))
	for _, member := range document {
		if !replaced[member.Key] {
			restamped = append(restamped, member)
		}
	}
	encoded, err := bson.Marshal(append(restamped, stamps...))
	if err != nil {
		return nil, fmt.Errorf("encoding the answer: %w", err)
	}
	return encoded, nil
}

// answersWithTakenEntries reports whether op's answer can hold entries the
// write took off its queue, so that the answer is their only copy: a pop
// removed them, a claim moved them under a lease nobody else knows. It decides
// whether BUG-0548's rule answers a write that fell short; isPopOpcode decides
// whether the words are pop's (claim-ack-spec 5.4).
func answersWithTakenEntries(op transport.Opcode) bool {
	return isPopOpcode(op) || op == transport.OpQueueClaim
}

// isPopOpcode reports whether op removes an entry and answers with it: the
// bucket pops of a fifo, a lifo and a heap bucket, and the store-field pop.
func isPopOpcode(op transport.Opcode) bool {
	switch op {
	case transport.OpFIFOPop, transport.OpLIFOPop, transport.OpHeapPop, transport.OpFieldPop:
		return true
	}
	return false
}

// poppedItemCount is how many entries a pop's answer holds: the length of its
// items array, and one for an answer that has none (a store-field pop's answer
// until it answers items).
func poppedItemCount(payload []byte) int {
	items, ok := bson.Raw(payload).Lookup("items").ArrayOK()
	if !ok {
		return 1
	}
	elements, err := items.Values()
	if err != nil || len(elements) == 0 {
		return 1
	}
	return len(elements)
}

func nodeIDs(nodes []ring.Node) []string {
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		ids = append(ids, n.ID)
	}
	return ids
}

// resolveDocumentIDs returns the payload every applier of a write applies, or
// nil when the payload as sent is already that and needs no rewrite.
//
// The payload is the only thing that reaches every applier: the owner applies
// it, each replica applies it, and a restart replays it from the write-ahead
// log. So two things are fixed here, once, before the entry is logged:
//
//   - A document that carries no id has one minted. Minting inside the handler
//     instead gave every applier its own id: replicas held the same document
//     under different keys, and each restart duplicated every keyless insert
//     (measured on a three-node cluster: 5 documents became 10 after one
//     restart of one node). For a queue element the same defect is worse — a
//     replayed push added a second element instead of overwriting the one
//     already written.
//   - Every now() becomes one instant, whether or not the write names its id, and in an update's operators and filter. An
//     applier reads no clock, so a now() left in the payload would be stored
//     as the sentinel document, never stamped by each copy.
//
// A request that names its ids and holds no now() is returned untouched, so
// the bulk path pays only the cost of looking, and an update with no now() is
// not decoded at all.
func resolveDocumentIDs(op transport.Opcode, payload []byte) ([]byte, error) {
	return resolveWritePayload(op, payload, true)
}

// resolveNowAtTheDoor is resolveDocumentIDs for a node that logs nothing (a
// standalone node, Server.fencedDispatch): it fixes now() and mints no id,
// which the handler does for itself there. A write without now() costs one
// scan of its bytes.
func resolveNowAtTheDoor(op transport.Opcode, payload []byte) ([]byte, error) {
	if !bytes.Contains(payload, nowSentinelKey) {
		return nil, nil
	}
	return resolveWritePayload(op, payload, false)
}

// resolveWritePayload is resolveDocumentIDs, minting missing ids only when
// mintIDs is set.
func resolveWritePayload(op transport.Opcode, payload []byte, mintIDs bool) ([]byte, error) {
	now := newNowStamp(payload)
	switch op {
	case transport.OpPut, transport.OpUpsert, transport.OpBTreeInsert:
		// A btree insert and an upsert are InsertRequests applied by
		// Server.InsertCtx, as a put is, so their key is minted and their
		// now() fixed by the same rule. A miss here is silent: no id minted, a
		// now() stored as the sentinel.
		return resolveInsert(payload, now, mintIDs)
	case transport.OpBatchPut:
		return resolveBatchInsert(payload, now, mintIDs, true)
	case transport.OpBatchUpsert:
		return resolveBatchInsert(payload, now, mintIDs, false)
	case transport.OpBlobWrite:
		// Blob metadata is stored as sent: no applier ever substituted now()
		// in it, so the door does not either.
		if !mintIDs {
			return nil, nil
		}
		return resolveBlobWrite(payload)
	case transport.OpFieldPush, transport.OpFieldPut:
		return resolveFieldWrite(payload, now, mintIDs)
	case transport.OpFIFOPush, transport.OpLIFOPush, transport.OpHeapPush:
		return resolvePush(payload, now, mintIDs)
	case transport.OpUpdate:
		return resolveUpdate(payload, now)
	case transport.OpFIFOPop, transport.OpLIFOPop, transport.OpHeapPop, transport.OpFieldPop:
		return nil, resolvePop(payload)
	case transport.OpQueueClaim:
		return nil, resolveClaim(payload)
	case transport.OpQueueAck, transport.OpQueueRelease:
		return nil, resolveLease(payload, false)
	case transport.OpQueueExtend:
		return nil, resolveLease(payload, true)
	case transport.OpDeadList:
		return nil, resolveDeadList(payload)
	case transport.OpDeadRequeue:
		return nil, resolveDeadMove(payload, "requeue")
	case transport.OpDeadDiscard:
		return nil, resolveDeadMove(payload, "discard")
	}
	return nil, nil
}

// resolvePop refuses, before anything is logged, a pop whose limit is outside
// 1 to 100: the cap is the same on every node, so the door can apply it, and
// a pop refused only by its handler would be logged and shipped first. It
// reads the limit alone, which a bucket pop and a field pop name alike, and
// stamps nothing: the result ceiling is the bucket owner's to stamp
// (Cluster.stampAtOwner). A limit that is not a number is left to the
// handler, whose decode refuses it in its own words.
func resolvePop(payload []byte) error {
	limit, isNumber := bson.Raw(payload).Lookup("limit").AsInt64OK()
	if !isNumber {
		return nil
	}
	_, err := popLimit(int(limit))
	return err
}

// namesID reports whether document carries a non-empty string _id_.
func namesID(document map[string]interface{}) bool {
	id, ok := document["_id_"].(string)
	return ok && id != ""
}

// emptyDocumentID reports whether document carries an _id_ that is present as
// an empty string. An absent _id_ asks for a generated key; an empty one names
// a key nothing can find, so it is refused rather than silently replaced
// (BUG-0153). A non-string _id_ keeps the documented substitution.
func emptyDocumentID(document map[string]interface{}) bool {
	id, ok := document["_id_"].(string)
	return ok && id == ""
}

// refuseEmptyDocumentID is the refusal of an empty-string _id_, or nil.
// database and bucket name where it was found so the refusal says what to fix.
func refuseEmptyDocumentID(document map[string]interface{}, database, bucket string) error {
	if !emptyDocumentID(document) {
		return nil
	}
	return &emptyIDError{database: database, bucket: bucket}
}

// emptyIDError is the refusal of a document whose _id_ is an empty string. Its
// text is built from the bucket and the database, never from the document's
// content.
type emptyIDError struct {
	database, bucket string
	// batchPrefix locates the document in a batch, set by inBatch.
	batchPrefix string
}

func (e *emptyIDError) Error() string {
	return fmt.Sprintf("%sThe _id_ of a document in bucket %q (database %q) is an empty string. "+
		"An _id_ must be a non-empty string, or omit it to get a generated key.",
		e.batchPrefix, e.bucket, e.database)
}

// withMintedID returns document with a new _id_, and the id. what names the
// id in the error.
func withMintedID(document map[string]interface{}, what string) (map[string]interface{}, string, error) {
	id, err := ids.NewDocumentID()
	if err != nil {
		return nil, "", fmt.Errorf("generating %s: %w", what, err)
	}
	if document == nil {
		document = make(map[string]interface{})
	}
	document["_id_"] = id
	return document, id, nil
}

// encodeResolved encodes a rewritten request; what names it in the error.
func encodeResolved(request any, what string) ([]byte, error) {
	rewritten, err := bson.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encoding %s with its resolved ids and now(): %w", what, err)
	}
	return rewritten, nil
}

func resolveInsert(payload []byte, now *nowStamp, mintIDs bool) ([]byte, error) {
	var req InsertRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding insert request to resolve its key: %w", err)
	}
	if err := refuseEmptyDocumentID(req.Data, req.Database, req.Bucket); err != nil {
		return nil, err
	}
	req.Data = now.fields(req.Data)
	minting := mintIDs && req.Key == "" && !namesID(req.Data)
	if minting {
		var err error
		if req.Data, req.Key, err = withMintedID(req.Data, "document id"); err != nil {
			return nil, err
		}
	}
	if !minting && !now.replaced {
		return nil, nil
	}
	return encodeResolved(req, "insert request")
}

// resolveBatchInsert fixes a bulk write's ids and now(). refuseRepeats is set
// for BATCH_PUT, whose repeated _id_ is refused here, before the log, and not
// for BATCH_UPSERT, which keeps the last occurrence in the store.
func resolveBatchInsert(payload []byte, now *nowStamp, mintIDs, refuseRepeats bool) ([]byte, error) {
	var req BatchInsertRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding batch insert request to resolve its keys: %w", err)
	}
	minted := false
	for position, document := range req.Data {
		if err := refuseEmptyDocumentID(document, req.Database, req.Bucket); err != nil {
			return nil, inBatch(err, position+1, "")
		}
		document = now.fields(document)
		if mintIDs && !namesID(document) {
			var err error
			if document, _, err = withMintedID(document, "document id"); err != nil {
				return nil, err
			}
			minted = true
		}
		req.Data[position] = document
	}
	if refuseRepeats {
		if err := refuseRepeatedIDs(req.Data, req.Database, req.Bucket); err != nil {
			return nil, err
		}
	}
	if !minted && !now.replaced {
		return nil, nil
	}
	return encodeResolved(req, "batch insert request")
}

func resolveBlobWrite(payload []byte) ([]byte, error) {
	var req BlobWriteRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding blob write request to resolve its key: %w", err)
	}
	if req.Key != "" {
		return nil, nil
	}
	key, err := ids.NewDocumentID()
	if err != nil {
		return nil, fmt.Errorf("generating blob key: %w", err)
	}
	req.Key = key
	return encodeResolved(req, "blob write request")
}

// resolveFieldWrite mints a field element's _id_ for the same reason as a
// queue element's: a heap field keys its element by it, and minted on each
// replica the instances would diverge. Every field write follows the one rule.
func resolveFieldWrite(payload []byte, now *nowStamp, mintIDs bool) ([]byte, error) {
	var req FieldRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding field request to resolve its element id: %w", err)
	}
	if err := refuseEmptyDocumentID(req.Data, req.Database, req.Bucket); err != nil {
		return nil, err
	}
	req.Data = now.fields(req.Data)
	minting := mintIDs && !namesID(req.Data)
	if minting {
		var err error
		if req.Data, _, err = withMintedID(req.Data, "element id"); err != nil {
			return nil, err
		}
	}
	if !minting && !now.replaced {
		return nil, nil
	}
	return encodeResolved(req, "field request")
}

// resolvePush mints a queue element's id inside the document, because that is
// what the stores key an element by: the segment header for FIFO/LIFO writes
// the document as-is, and the heap uses the document's _id_ as its Badger key.
// Without it, each applier mints its own.
func resolvePush(payload []byte, now *nowStamp, mintIDs bool) ([]byte, error) {
	var req PushRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding push request to resolve its element id: %w", err)
	}
	if err := refuseEmptyDocumentID(req.Data, req.Database, req.Bucket); err != nil {
		return nil, err
	}
	req.Data = now.fields(req.Data)
	minting := mintIDs && !namesID(req.Data)
	if minting {
		var err error
		if req.Data, _, err = withMintedID(req.Data, "element id"); err != nil {
			return nil, err
		}
	}
	if !minting && !now.replaced {
		return nil, nil
	}
	return encodeResolved(req, "push request")
}

// resolveUpdate fixes now() in every operator that carries a value, and in a
// multi update's filter, which every applier evaluates against its own copy.
// An update has no id to mint, so one without now() is not decoded.
func resolveUpdate(payload []byte, now *nowStamp) ([]byte, error) {
	if !now.present {
		return nil, nil
	}
	var req UpdateRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("decoding update request to fix its now(): %w", err)
	}
	req.Set = now.fields(req.Set)
	req.Push = now.fields(req.Push)
	req.AddToSet = now.fields(req.AddToSet)
	req.Min = now.fields(req.Min)
	req.Max = now.fields(req.Max)
	req.Filter = now.fields(req.Filter)
	if !now.replaced {
		return nil, nil
	}
	return encodeResolved(req, "update request")
}

// frameMeta is the routing metadata decoded from a client frame in a single
// BSON pass. The code previously decoded the same payload three times — once
// for ring scope, once for write concern, once for the WAL key column.
type frameMeta struct {
	Bucket        string        `bson:"bucket"`
	Database      string        `bson:"database"`
	Name          string        `bson:"name"`
	Key           bson.RawValue `bson:"key"`
	ID            bson.RawValue `bson:"id"`
	WriteConcern  string        `bson:"writeconcern"`
	WriteConcern2 string        `bson:"write_concern"`
	// Multi and Filter are an UPDATE's scan request (build step 12c), read
	// here so the door judges a filtered update with no second decode. Filter
	// is kept raw: it is only asked whether it holds anything.
	Multi  bool          `bson:"multi"`
	Filter bson.RawValue `bson:"filter"`
}

// decodeFrameMetaErr is decodeFrameMeta with the decode error kept, for the one
// caller that must not fail open: the authorization gate refuses a payload it
// cannot read (BUG-0113), so it cannot use the best-effort form. Both go
// through this single bson.Unmarshal so the two readings cannot drift
// (BUG-0098). site and op are for the request-decode hook.
func decodeFrameMetaErr(site string, op transport.Opcode, payload []byte) (m frameMeta, err error) {
	if len(payload) == 0 {
		return m, nil
	}
	noteRequestDecode(site, op, payload)
	// Split rather than `return m, bson.Unmarshal(payload, &m)`: the spec does
	// not order the read of m against the call that writes it.
	err = bson.Unmarshal(payload, &m)
	return m, err
}

func decodeFrameMeta(payload []byte) (m frameMeta) {
	m, _ = decodeFrameMetaErr("decodeFrameMeta", 0, payload) // best-effort: zero values mean "absent"
	return m
}

// scope reports what a frame is scoped to, so it can be placed on the ring. It
// has to be opcode-aware: DDL requests name a bucket or database in a "name"
// field while data requests use "bucket", and misreading the payload would
// place a bucket creation on the wrong replica set or broadcast a single
// bucket's creation cluster-wide.
func (m frameMeta) scope(op transport.Opcode) (bucket, database string) {
	switch op {
	case transport.OpCreateBucket, transport.OpDeleteBucket, transport.OpDeclareStoreFields, transport.OpAlterBucket:
		return m.Name, m.Database
	case transport.OpCreateDB, transport.OpDeleteDB:
		return "", m.Name
	}
	return m.Bucket, m.Database
}

// writeConcern reports the per-request durability requirement; zero means the
// request named none. Both the BSON default naming ("writeconcern") and the
// underscored form used in JSON config ("write_concern") are accepted, so a
// client need not know which the server's struct tags imply. A value that is
// not a write concern is an error, never a silent `one`.
func (m frameMeta) writeConcern() (WriteConcernLevel, error) {
	switch {
	case strings.TrimSpace(m.WriteConcern) != "":
		return ParseWriteConcern(m.WriteConcern)
	case strings.TrimSpace(m.WriteConcern2) != "":
		return ParseWriteConcern(m.WriteConcern2)
	}
	return 0, nil
}
