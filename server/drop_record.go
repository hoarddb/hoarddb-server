package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// The drop record (replication dispatch 10, R8-C).
//
// A drop names the incarnation it removes and is delivered to every member.
// Every node that applies a drop entry — the owner, a replica, a replay — and
// the "dropped here; drop your copy" path leave a record of it:
//
//	'd' ‖ storage.PlacementKey(database, bucket) ‖ uvarint(incarnation)  →  {origin_seq, epoch}
//
// under storage.NSReplication. While it stands, nothing lands a copy of that
// incarnation on this node (a pull's materialise refuses it), a holder of it
// is not counted as the bucket's (the catalog question), and the copy
// question answers it (ReplCopy.Dropped). It is not the database-generation
// tombstone ('g', generation.go): that one records a dropped database
// incarnation, this one a dropped bucket incarnation.
//
// A release, handleMigrateDone and G-6 (d) delete a copy without being a drop
// entry, and write no record (review M-3): the copy they delete is the live
// incarnation, which this node may be asked to hold again.
//
// The tombstone sweep deletes a record once every current member, and every
// node removed within the membership history, has answered that it holds no
// copy of that incarnation; a removed node that has aged out of the history is
// gone and is not asked. There is no in-memory map: the readers are a pull, a
// question and a hand-off, none of them hot, and each does one Get.

const (
	dropRecordKind byte = 'd'
)

// droppedIncarnation is what a drop entry's apply knows of the drop: the
// incarnation it removes, the origin's sequence for the entry, and the
// membership epoch this node applied it at.
type droppedIncarnation struct {
	incarnation uint64
	originSeq   uint64
	epoch       uint64
}

type dropEntryCtxKey struct{}

// dropEntryFrom returns what withDropEntry attached.
func dropEntryFrom(ctx context.Context) (droppedIncarnation, bool) {
	dropped, ok := ctx.Value(dropEntryCtxKey{}).(droppedIncarnation)
	return dropped, ok
}

// dropRecord is the value of a 'd' record.
type dropRecord struct {
	OriginSeq uint64 `bson:"origin_seq"`
	Epoch     uint64 `bson:"epoch"`
}

// dropRecordNamePrefix is the prefix of every drop record of one name. The
// placement key is length-prefixed, so no name's prefix is another's.
func dropRecordNamePrefix(database, bucket string) []byte {
	return storage.NodeKey(storage.NSReplication, []byte{dropRecordKind}, storage.PlacementKey(database, bucket, nil))
}

// dropRecordKey is the key of the record of one dropped incarnation.
func dropRecordKey(database, bucket string, incarnation uint64) []byte {
	return binary.AppendUvarint(dropRecordNamePrefix(database, bucket), incarnation)
}

// setDropRecord adds the record of dropped to batch.
func (s *Server) setDropRecord(batch storage.KVBatch, database, bucket string, dropped droppedIncarnation) error {
	encoded, err := bson.Marshal(dropRecord{OriginSeq: dropped.originSeq, Epoch: dropped.epoch})
	if err != nil {
		return fmt.Errorf("encoding the drop record of bucket %q in database %q: %w", bucket, database, err)
	}
	if err := batch.Set(dropRecordKey(database, bucket, dropped.incarnation), encoded); err != nil {
		return fmt.Errorf("writing the drop record of bucket %q in database %q: %w", bucket, database, err)
	}
	return nil
}

// dropRecorded reports whether this node recorded incarnation of
// database/bucket dropped.
func (s *Server) dropRecorded(database, bucket string, incarnation uint64) (bool, error) {
	snapshot := s.kv.NewSnapshot()
	defer snapshot.Discard()
	_, err := snapshot.Get(dropRecordKey(database, bucket, incarnation))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, storage.ErrKeyNotFound):
		return false, nil
	default:
		return false, fmt.Errorf("reading the drop record of bucket %q in database %q: %w", bucket, database, err)
	}
}

// heldIncarnation is the incarnation of the copy of database/bucket recorded
// under (slot, id).
func (s *Server) heldIncarnation(database string, slot uint16, id uint64) (uint64, error) {
	snapshot := s.kv.NewSnapshot()
	defer snapshot.Discard()
	st, err := store.LoadBucketState(snapshot, slot, storage.LegacyDatabaseID(database), id)
	if err != nil {
		return 0, err
	}
	return st.Incarnation, nil
}

// recordDropOfNoCopy is a drop entry's apply on a node that holds no copy of
// the incarnation it names: nothing is deleted, the drop is recorded, and,
// when clearPending says the node holds no copy of the name at all, the name's
// placement marks, awaiting records and needs-a-copy record go with it. A node
// that holds a newer incarnation keeps them: they are that incarnation's.
func (s *Server) recordDropOfNoCopy(database, bucket string, dropped droppedIncarnation, clearPending bool) error {
	batch := s.kv.NewBatch()
	defer batch.Discard()
	if err := s.setDropRecord(batch, database, bucket, dropped); err != nil {
		return err
	}
	if clearPending {
		if err := batch.Delete(placementMarkKey(placementOf(database, bucket))); err != nil {
			return fmt.Errorf("deleting the placement marks of bucket %q in database %q: %w", bucket, database, err)
		}
		snapshot := s.kv.NewSnapshot()
		defer snapshot.Discard()
		if err := deleteNodeRecords(snapshot, batch, storage.AwaitingRecordKind, bucketRecordScope(placementOf(database, bucket)), nil); err != nil {
			return fmt.Errorf("deleting the awaiting records of bucket %q in database %q: %w", bucket, database, err)
		}
		if err := batch.Delete(needsCopyKey(placementOf(database, bucket))); err != nil {
			return fmt.Errorf("deleting the needs-a-copy record of bucket %q in database %q: %w", bucket, database, err)
		}
	}
	if err := batch.Commit(true); err != nil {
		return fmt.Errorf("committing the drop record of bucket %q in database %q: %w", bucket, database, err)
	}
	return nil
}
