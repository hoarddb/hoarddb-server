package wire

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// defaultMemoryCapMB is the cap of the volatile store for a caller that opens a node directly (a
// test or a benchmark). The server resolves the product's default, 25 percent of the machine's
// memory, before it gets here.
const defaultMemoryCapMB = 256

// MemoryGauge is the volatile store's fill. *storage.MemoryKV implements it.
type MemoryGauge interface {
	// Fill returns the bytes the store holds and its cap; a cap of 0 means none.
	Fill() (used, capBytes int64)
}

// logged reports whether the record of a write is appended to the retained log. Every record is, except
// one of a memory database's user buckets: its declarations (_buckets) are durable, its data is not.
func logged(dbRow DatabaseInfo, op cluster.Op) bool {
	return !dbRow.Memory || op.BucketID == machine.SystemBucketID
}

// opAddsBytes is true for a write that can grow the volatile store, so the cap can refuse it; a write that
// only removes is always admitted, or nothing could free space at the cap. An OpStoreVerb with no field or
// an unknown verb counts as growing, the safe side of the refusal.
func opAddsBytes(op cluster.Op) bool {
	switch op.Class {
	case cluster.OpDelete, cluster.OpAck, cluster.OpRelease:
		return false
	case cluster.OpStoreVerb:
		if len(op.Fields) == 0 {
			return true
		}
		verb := op.Fields[0].Verb
		return verb != cluster.VerbPop && verb != cluster.VerbTake
	}
	return true
}

// memoryCapRefusal is the refusal of a growing write to a memory database whose store is at its cap, or nil.
// It runs before the write takes a position and outside the pair lock, so it can admit a write that pushes
// the store over the cap by one batch: the cap bounds growth, it is not an exact limit. A read never asks.
func (w *Writer) memoryCapRefusal(req WriteRequest, dbRow DatabaseInfo) error {
	if !dbRow.Memory || req.Op.BucketID == machine.SystemBucketID || !opAddsBytes(req.Op) || w.cfg.MemoryGauge == nil {
		return nil
	}
	gauge := w.cfg.MemoryGauge()
	if gauge == nil {
		return nil
	}
	used, capBytes := gauge.Fill()
	if capBytes <= 0 || used < capBytes {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"database %q is a memory database and this node's memory store holds %d bytes of its %d byte limit (storage.memory_cap_mb), "+
			"so this write was refused and nothing was changed. Run 'drop bucket %s in %s' to free a whole bucket (deleting documents frees "+
			"nothing until the store compacts, so it will not make room at once), or raise storage.memory_cap_mb and restart this node. "+
			"A restart empties every memory database on this node, so copy out what you need first", dbRow.Name, used, capBytes, w.capBucketName(req.DBID, req.Op.BucketID), dbRow.Name)}
}

// capBucketName is the bucket as the cap refusal names it: its name from the declaration cache, or "bucket <id>"
// when the cache holds no name, as fillSchemaNotCurrent does.
func (w *Writer) capBucketName(dbID, bucketID uint64) string {
	if view := w.cfg.Schema.View(dbID, bucketID); view.Present && view.Name != "" {
		return view.Name
	}
	return fmt.Sprintf("bucket %d", bucketID)
}
