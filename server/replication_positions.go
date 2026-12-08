package server

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
)

// A node's replication positions live in its store, under namespace
// storage.NSReplication (spec §19.3.8). Three record kinds, told apart by the
// first byte after the namespace:
//
//	"p" ‖ uvarint(len(source)) ‖ source                          the stream position of one source
//	"f" ‖ uvarint(len(source)) ‖ source ‖ PlacementKey(db, bkt)  a snapshot position, 8 bytes big-endian
//	"l" ‖ uvarint(len(source)) ‖ source ‖ bucket                 a snapshot position by bare name (before placement by database)
//
// A fourth source-keyed kind, "s", records an entry of the source this node
// refused as too large for its store (batchSizeRefusal, cluster_memtable.go); it is
// read at start after the positions, to hold one below it.
//
// The namespace holds a further kind that is not a position: "g", a dropped
// database generation (generation.go), keyed by database and not by source.
// The start scan reads the three position kinds only, each by its own range,
// so a "g" record is never taken for a position and never read at start.
//
// Nothing here is written per replicated frame. The log is the record of a
// stream position (rebuildPositionsFromLog); a "p" record is a checkpoint for
// the moves the log cannot carry, and for a log that has been pruned.
const (
	positionRecordKind byte = 'p'
	seededRecordKind   byte = 'f'
	legacyRecordKind   byte = 'l'
)

// positionRecord is the value of a "p" record. Incarnation and Log are the
// source's incarnation and log id the position was learned under, recorded by
// the handshake's rebase (stream_handshake.go); a record written by a build
// before the handshake has neither, and the source's chain judges it as a
// position learned before chains existed. Log is new with the handshake: a
// record from an earlier build decodes without it.
type positionRecord struct {
	Incarnation    []byte `bson:"incarnation"`
	AppliedThrough uint64 `bson:"applied_through"`
	RebasedAt      uint64 `bson:"rebased_at"`
	Log            []byte `bson:"log,omitempty"`
	// Clamped says a rebase once lowered the position: the source's log went
	// backwards (recordedStream.clamped). New with replication dispatch 10b;
	// absent from a record of an earlier build, which reads as false.
	Clamped bool `bson:"clamped,omitempty"`
	// VoidedAbove and VoidedThrough are the source's orphan void
	// (replica_orphans.go): its entries in this node's log at or below local
	// sequence VoidedThrough whose own sequence is above VoidedAbove were
	// logged by a run past an entry that stopped it, never applied, and are
	// neither counted nor replayed. New with BUG-0521; absent, nothing is void.
	VoidedAbove   uint64 `bson:"voided_above,omitempty"`
	VoidedThrough uint64 `bson:"voided_through,omitempty"`
}

// sourceKeyPrefix is the key prefix of one record kind of one source.
func sourceKeyPrefix(kind byte, source string) []byte {
	return storage.NodeKey(storage.NSReplication,
		[]byte{kind}, binary.AppendUvarint(nil, uint64(len(source))), []byte(source))
}

func positionKey(source string) []byte {
	return sourceKeyPrefix(positionRecordKind, source)
}

func seededKey(source, database, bucket string) []byte {
	return append(sourceKeyPrefix(seededRecordKind, source), storage.PlacementKey(database, bucket, nil)...)
}

func legacySeededKey(source, bucket string) []byte {
	return append(sourceKeyPrefix(legacyRecordKind, source), bucket...)
}

// keyPrefixEnd is the smallest key greater than every key that starts with
// prefix.
func keyPrefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

func encodeFloor(sequence uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, sequence)
}

func decodeFloor(encoded []byte) (uint64, error) {
	if len(encoded) != 8 {
		return 0, fmt.Errorf("a snapshot position is 8 bytes, this one is %d", len(encoded))
	}
	return binary.BigEndian.Uint64(encoded), nil
}

// replicationStatePath returns the file the previous build kept its positions
// in. Nothing writes it any more; it is read once, by
// importLegacyReplicationState.
func replicationStatePath(dataDir string) string {
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, "replication_state.bson")
}

// importLegacyReplicationState moves the positions of replication_state.bson
// into the store and deletes the file. It runs for every start, clustered or
// standalone: the file's fate is a property of the data directory, not of the
// cluster (BUG-0216), so a node that ran clustered and now starts standalone
// leaves no plaintext peer ids and database/bucket names behind, and the
// positions are in the store where a later clustered start reads them.
//
// The positions are committed in one batch and synced before the delete, so a
// file that is gone never had a position that was not durable. It is deleted
// and not kept under another name because it holds peer ids and
// database/bucket names in plaintext, which a sealed node must not leave on its
// disk, and because a file that is left behind is a file a later start can
// import over a position that has since moved down.
//
// A crash between the sync and the delete leaves the file in place, and the
// next start imports it again. That is safe because the import only raises: a
// position already in the store is replaced by the file's only when the file's
// is higher. So an import that runs twice neither counts anything twice nor
// lowers a position the store has moved past since.
//
// remove is the delete, nil for os.Remove; a test passes one that fails to
// build a crash between the sync and the delete.
func importLegacyReplicationState(dataDir string, kv storage.KV, logger *slog.Logger, remove func(string) error) error {
	path := replicationStatePath(dataDir)
	if path == "" {
		return nil
	}
	stateBytes, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("reading the replication state file %s: %w", path, err)
	}
	var legacy replicationState
	if err := bson.Unmarshal(stateBytes, &legacy); err != nil {
		// Starting without these positions can apply a re-sent entry twice — a
		// duplicate queue element, a second pop — and that is a trade only the
		// operator can accept. The server does not move the file itself: a file
		// it set aside would be a silent decision, and one it deleted would take
		// the evidence with it.
		return fmt.Errorf("the replication state file %s cannot be read: %w. "+
			"It holds this node's replication positions and snapshot positions, "+
			"and without them entries that peers re-send may be applied twice (a queue can gain a duplicate element). "+
			"To start without them, move the file aside and start the node again: mv %s %s.unreadable. "+
			"On a node whose store is encrypted, the moved file still holds peer ids and bucket names in plaintext "+
			"and the encryption audit flags it under that name too: delete it once you no longer need it",
			path, err, path, path)
	}
	importer := newPositionImporter(kv)
	defer importer.discard()
	if err := importer.addAll(legacy); err != nil {
		return fmt.Errorf("importing the replication state file %s: %w", path, err)
	}
	if err := importer.commitSynced(); err != nil {
		return fmt.Errorf("committing the replication state file %s: %w", path, err)
	}
	if remove == nil {
		remove = os.Remove
	}
	if err := remove(path); err != nil {
		return fmt.Errorf("the positions in %s are imported, but the file could not be deleted: %w; "+
			"remove it by hand (rm %s) and start the node again", path, err, path)
	}
	logger.Info("imported the replication state file into the node's store",
		"path", path, "sources", len(legacy.AppliedFrom), "seeded_sources", len(legacy.SeededThrough))
	return nil
}

// positionImporter writes a legacy state file's positions as raise-only sets.
// A state file can hold one position per bucket ever seeded, so it commits in
// pieces when one batch would be too big to commit atomically; every piece is
// idempotent, which is what makes the pieces safe.
type positionImporter struct {
	kv        storage.KV
	snapshot  storage.KVSnapshot
	batch     storage.KVBatch
	batchSize int64
}

func newPositionImporter(kv storage.KV) *positionImporter {
	return &positionImporter{kv: kv, snapshot: kv.NewSnapshot(), batch: kv.NewBatch()}
}

func (importer *positionImporter) discard() {
	importer.batch.Discard()
	importer.snapshot.Discard()
}

func (importer *positionImporter) addAll(legacy replicationState) error {
	for source, sequence := range legacy.AppliedFrom {
		if err := importer.addPosition(source, sequence); err != nil {
			return err
		}
	}
	for source, perKey := range legacy.SeededThrough {
		for key, floor := range perKey {
			storedKey := legacySeededKey(source, key)
			if database, bucket, qualified := strings.Cut(key, seededStateKeySeparator); qualified {
				storedKey = seededKey(source, database, bucket)
			}
			if err := importer.addFloor(storedKey, floor); err != nil {
				return err
			}
		}
	}
	return nil
}

func (importer *positionImporter) addPosition(source string, sequence uint64) error {
	key := positionKey(source)
	record := positionRecord{AppliedThrough: sequence}
	stored, err := importer.snapshot.Get(key)
	switch {
	case err == nil:
		if err := bson.Unmarshal(stored, &record); err != nil {
			return fmt.Errorf("decoding the position record of source %q: %w", source, err)
		}
		record.AppliedThrough = max(record.AppliedThrough, sequence)
	case !errors.Is(err, storage.ErrKeyNotFound):
		return fmt.Errorf("reading the position record of source %q: %w", source, err)
	}
	encoded, err := bson.Marshal(record)
	if err != nil {
		return fmt.Errorf("encoding the position record of source %q: %w", source, err)
	}
	return importer.set(key, encoded)
}

func (importer *positionImporter) addFloor(key []byte, floor uint64) error {
	stored, err := importer.snapshot.Get(key)
	switch {
	case err == nil:
		existing, err := decodeFloor(stored)
		if err != nil {
			return fmt.Errorf("reading the stored snapshot position %x: %w", key, err)
		}
		floor = max(floor, existing)
	case !errors.Is(err, storage.ErrKeyNotFound):
		return fmt.Errorf("reading the stored snapshot position %x: %w", key, err)
	}
	return importer.set(key, encodeFloor(floor))
}

// set adds one record, committing the piece so far first if this one would not
// fit beside it.
func (importer *positionImporter) set(key, encoded []byte) error {
	size := int64(len(key) + len(encoded))
	if importer.batchSize > 0 && importer.batchSize+size > importer.kv.MaxBatchBytes()/2 {
		if err := importer.batch.Commit(false); err != nil {
			return fmt.Errorf("committing a piece of the import: %w", err)
		}
		importer.batch = importer.kv.NewBatch()
		importer.batchSize = 0
	}
	if err := importer.batch.Set(key, encoded); err != nil {
		return fmt.Errorf("adding %x to the import: %w", key, err)
	}
	importer.batchSize += size
	return nil
}

// commitSynced commits the last piece and makes everything durable.
func (importer *positionImporter) commitSynced() error {
	return importer.batch.Commit(true)
}
