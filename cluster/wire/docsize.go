package wire

import (
	"bytes"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

// documentEnvelopeReserve is the room kept under the peer message bound for the framing a
// document travels in: the forward header, the operation header and the pair record a replica
// receives. It is the reserve the legacy blob ceiling keeps under a frame
// (config.BlobFrameReserve), for the same reason, and it is far larger than those headers, so a
// document that passes the check below cannot be refused for its body by peer.Network.Call nor
// by the replication lane.
const documentEnvelopeReserve = 64 << 10

// maxDocumentBytes is the largest document a member accepts: the body a member may send in one
// message less the reserve. It is computed from the peer's own default bound, and node_cluster.go
// leaves peer.Config.MaxMessageBytes zero so a Network takes exactly that default
// (TestAZeroMessageBoundTakesTheDefaultTheDocumentLimitIsBuiltOn pins it). A caller that sets
// MaxMessageBytes must derive this limit from the Network it runs, or the two drift.
const maxDocumentBytes = peer.DefaultMaxMessageBytes - documentEnvelopeReserve

// documentBytes is the payload a document adds to a message: its encoded id and every field
// value it carries. The headers around them are the reserve above, so this sum is the size the
// entry judges in bytes.
func documentBytes(op cluster.Op) int {
	bytes := len(op.EncID) + len(op.IDValue)
	for _, field := range op.Fields {
		bytes += len(field.Value)
	}
	return bytes
}

// opPayloadBytes is the payload an operation carries from a client: ids, field values and guard
// values, the parts a client controls. It is what the write funnel measures, and it covers an
// update's $set values and a verb's argument as documentBytes covers a document.
func opPayloadBytes(op cluster.Op) int {
	bytes := documentBytes(op)
	for _, term := range op.Guard {
		bytes += len(term.Value)
	}
	return bytes
}

// sizeText prints a size so that two sizes near the limit stay distinguishable: the exact byte
// count and MiB to two decimals.
func sizeText(size int) string {
	return fmt.Sprintf("%d bytes (%.2f MiB)", size, float64(size)/(1<<20))
}

// writeTooLarge is the refusal of a write whose operation exceeds maxDocumentBytes, for the
// funnel every write passes: it knows the slot and database ids but no names.
func writeTooLarge(size int) error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondWriteTooLarge, map[string]string{
		"size": sizeText(size), "limit": sizeText(maxDocumentBytes),
	})}
}

// messageTooLarge is the refusal of a forward the transport refused for its size.
func messageTooLarge() error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondMessageTooLarge, map[string]string{
		"limit": sizeText(maxDocumentBytes),
	})}
}

// documentTooLarge is the refusal of a document over maxDocumentBytes, for a caller that knows
// the bucket and database it was addressed to.
func documentTooLarge(db, bucket, id string, size int) error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondDocumentTooLarge, map[string]string{
		"id": id, "db": db, "bucket": bucket,
		"size": sizeText(size), "limit": sizeText(maxDocumentBytes),
	})}
}

// clusterBatchBytes is the one batch bound every member can commit, whatever memtable it runs: the
// batch bound of the smallest memtable a member may run. The peer message bound cannot stand in
// for it (16 MiB is more than 15% of any memtable a member runs), so this is the bound the
// message-size constant above is paired with: the message bound limits what travels, this limits what
// a copy has to commit. A copy applies the owner's record under its own store and must never
// refuse it ("a copy must not refuse", BUG-0956), so the owner judges every write against this
// constant and never against its own memtable alone.
var clusterBatchBytes = config.MemtableBatchBytes(config.MinMemtableMB)

// batchLimit is the largest batch the owner lets one write build: the cluster-wide bound, or this
// node's own when that is smaller (a store that reports no bound takes the cluster's).
func (a *DocumentApplier) batchLimit() int64 {
	if own := a.kv.MaxBatchBytes(); own > 0 && own < clusterBatchBytes {
		return own
	}
	return clusterBatchBytes
}

// documentSizes walks the scalar fields of one document in a single key-only pass and returns what
// they hold now (stored) and what they would hold if the fields in next took the sizes next gives
// (result; a size of 0 removes the field). Both include the encoded id, as documentBytes does, so
// the figure is comparable to maxDocumentBytes. It reads no value on a store that can size one
// without copying it, and it is O(the declared scalar fields of this one document): store fields
// live in another namespace and are never walked.
func documentSizes(snapshot storage.KVSnapshot, prefix, encID []byte, next map[uint16]int64) (stored, result int64, err error) {
	stored = int64(len(encID))
	result = stored
	for _, size := range next {
		result += size
	}
	it := snapshot.NewIterator(storage.DocumentIterOptions(prefix))
	defer it.Close()
	sizer, sized := it.(storage.ValueSizer)
	var successor []byte
	// The walk seeks past each key instead of stepping with Next: a field rewritten many times in
	// one memtable has a version for each write, and Next would visit them all, so the cost of an
	// update to a hot document would grow with its write count. A seek is the same few
	// microseconds however many versions the key has.
	for it.Seek(prefix); it.Valid(); it.Seek(successor) {
		var size int64
		if sized {
			size, err = sizer.ValueSize()
		} else {
			var value []byte
			value, err = it.Value()
			size = int64(len(value))
		}
		if err != nil {
			return 0, 0, fmt.Errorf("sizing a field of document %x: %w", encID, err)
		}
		stored += size
		key := it.Key()
		successor = append(append(successor[:0], key...), 0)
		if len(key) == len(prefix)+2 && bytes.HasPrefix(key, prefix) {
			if _, replaced := next[fieldIDOf(key)]; replaced {
				continue
			}
		}
		result += size
	}
	if err := it.Err(); err != nil {
		return 0, 0, fmt.Errorf("sizing the fields of document %x: %w", encID, err)
	}
	return stored, result, nil
}

// fieldIDOf is the field id a scalar field key ends in (store.FieldKey).
func fieldIDOf(key []byte) uint16 {
	return uint16(key[len(key)-2])<<8 | uint16(key[len(key)-1])
}

// resultTooLarge is the refusal of a write that would leave a document over maxDocumentBytes. It
// is for the owner's precondition only: a copy applies the record without judging it.
func resultTooLarge(result int64) string {
	return fmt.Sprintf("this write would leave the document at %s, and a document holds at most %s because it is read back whole in one message. "+
		"Nothing was changed. Unset a field to make room, keep large content outside the document, or store it in a blobStore field (see Large file stores in the user guide)",
		sizeText(int(result)), sizeText(maxDocumentBytes))
}

// growsPastTheBound reports whether a write that takes a document from stored to result bytes must
// be refused: the result is over the bound and larger than what is stored. A write that does not
// grow the document is never refused, because a document can already be over the bound (written
// before the bound existed) and an operator must be able to shrink it back.
// The stored size sums the storage layer's value sizes, which for a value kept in the value log run a
// few bytes high, while the result uses exact sizes for the fields being replaced. Under the bound that
// errs towards refusing; on a document that already exceeds the bound a replacement a few bytes bigger can
// pass. That only affects a document written before the bound existed and fields of 1 KiB or more, and
// is accepted.
func growsPastTheBound(stored, result int64) bool {
	return result > maxDocumentBytes && result > stored
}
