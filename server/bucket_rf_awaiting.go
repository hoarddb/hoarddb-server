package server

import (
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The owner's awaiting records of the factor alter
// (bucket-replication-rev8-spec §3.3). An increase newly places members that
// hold nothing of the bucket; the owner records each one, in the alter's own
// apply batch, until that member's copy is seeded. Nothing at rest: a record
// lives only while a copy is pending, and the in-memory map holds only the
// buckets that have one. The write path reads the map through rule F5
// (awaitingFor): an awaiting member is addressed nothing of the bucket but the
// alter.

// awaitingRecord is the value of one 'a' record: the term and the sequence of
// the alter that placed the member, the database generation of the bucket's
// incarnation, and when the alter applied (wall-clock seconds, read only by the
// listings). 73 bytes of BSON.
type awaitingRecord struct {
	Term       int64 `bson:"term"`
	AlterSeq   int64 `bson:"alter_seq"`
	Generation int64 `bson:"generation"`
	Since      int64 `bson:"since"`
}

// awaitingPrefix is the prefix of every 'a' record.
func awaitingPrefix() []byte {
	return storage.NodeKey(storage.NSReplication, []byte{storage.AwaitingRecordKind})
}

// awaitingKey is the key of the record of member for the bucket placed by key:
// the kind byte 'a', then the placement key, then uvarint(len(member)) and the
// member. The placement key starts with the database, so one database's
// records are one prefix.
func awaitingKey(key placementKey, member string) []byte {
	return storage.NodeKey(storage.NSReplication, []byte{storage.AwaitingRecordKind},
		[]byte(key.encoded), binary.AppendUvarint(nil, uint64(len(member))), []byte(member))
}

// writeAwaiting puts one awaiting record per member into b.
func writeAwaiting(b storage.KVBatch, key placementKey, members []string, record awaitingRecord) error {
	if len(members) == 0 {
		return nil
	}
	encoded, err := bson.Marshal(record)
	if err != nil {
		return fmt.Errorf("encoding an awaiting record: %w", err)
	}
	for _, member := range members {
		if err := b.Set(awaitingKey(key, member), encoded); err != nil {
			return fmt.Errorf("writing the awaiting record of member %s: %w", member, err)
		}
	}
	return nil
}

// supersedeAwaiting deletes into b the awaiting record, as snap holds it, of
// every member of the bucket placed by key that keeps does not hold: a later
// alter supersedes their pending copies (spec §5.2 step 4, owner R9-Q1). R8
// has refused any alter that would still place one, so it is every member
// awaited. One prefix scan of the bucket's own records, O(pending records).
// It returns the members whose records it deleted.
func supersedeAwaiting(snap storage.KVSnapshot, b storage.KVBatch, key placementKey, keeps []ring.Node) ([]string, error) {
	prefix := append(awaitingPrefix(), key.encoded...)
	iterator := snap.NewIterator(storage.IterOptions{Lower: prefix, Upper: keyPrefixEnd(prefix)})
	defer iterator.Close()
	var superseded []string
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
		_, member, err := parseAwaitingKey(iterator.Key()[len(awaitingPrefix()):])
		if err != nil {
			return nil, err
		}
		if nodeListed(keeps, member) {
			continue
		}
		if err := b.Delete(awaitingKey(key, member)); err != nil {
			return nil, fmt.Errorf("deleting the awaiting record of member %s: %w", member, err)
		}
		superseded = append(superseded, member)
	}
	if err := iterator.Err(); err != nil {
		return nil, fmt.Errorf("walking the awaiting records of a bucket: %w", err)
	}
	return superseded, nil
}

// deleteNodeRecords deletes into b every NSReplication record of kind under
// scope, as snap holds them: one bucket's (bucketRecordScope) or one
// database's (databaseRecordScope). With generations, only the records whose
// value's generation is one of them: a drop of an old generation learned late
// leaves alone the record of a bucket recreated in a later one (spec §3.3).
// One prefix scan, O(the scope's records), never O(buckets). The 'a' and 'n'
// records use it.
func deleteNodeRecords(snap storage.KVSnapshot, b storage.KVBatch, kind byte, scope []byte, generations []int64) error {
	prefix := storage.NodeKey(storage.NSReplication, []byte{kind}, scope)
	iterator := snap.NewIterator(storage.IterOptions{Lower: prefix, Upper: keyPrefixEnd(prefix)})
	defer iterator.Close()
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
		if generations != nil {
			stored, err := iterator.Value()
			if err != nil {
				return fmt.Errorf("reading a record of kind %q: %w", kind, err)
			}
			generation, recorded := bson.Raw(stored).Lookup("generation").Int64OK()
			if !recorded || !slices.Contains(generations, generation) {
				continue
			}
		}
		if err := b.Delete(slices.Clone(iterator.Key())); err != nil {
			return fmt.Errorf("deleting a record of kind %q: %w", kind, err)
		}
	}
	if err := iterator.Err(); err != nil {
		return fmt.Errorf("walking the records of kind %q: %w", kind, err)
	}
	return nil
}

// bucketRecordScope is the part of a node record's key, after its kind, that
// every record of one bucket starts with: its placement key.
func bucketRecordScope(key placementKey) []byte {
	return []byte(key.encoded)
}

// databaseRecordScope is the part of a node record's key, after its kind, that
// every record of one database's buckets starts with: the placement key's
// first half, uvarint(len(database)) ‖ database. The length comes first, so it
// matches exactly one database.
func databaseRecordScope(database string) []byte {
	return append(binary.AppendUvarint(nil, uint64(len(database))), database...)
}

// parseAwaitingKey splits what follows the 'a' prefix into the bucket's
// placement key and the member.
func parseAwaitingKey(suffix []byte) (placementKey, string, error) {
	rest := suffix
	for part := 0; part < 2; part++ {
		length, read := binary.Uvarint(rest)
		if read <= 0 || uint64(len(rest)-read) < length {
			return placementKey{}, "", fmt.Errorf("an awaiting record's key %x does not hold a placement key", suffix)
		}
		rest = rest[read+int(length):]
	}
	placement := placementKey{encoded: string(suffix[:len(suffix)-len(rest)])}
	length, read := binary.Uvarint(rest)
	if read <= 0 || uint64(len(rest)-read) != length {
		return placementKey{}, "", fmt.Errorf("an awaiting record's key %x does not end in a member id", suffix)
	}
	return placement, string(rest[read:]), nil
}
