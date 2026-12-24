package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// holdFactsRecordVersion is byte 0 of the hold facts record.
const holdFactsRecordVersion = 0x01

// holdFactsHeaderBytes is version, header flags, covered epoch and wait count.
const holdFactsHeaderBytes = 1 + 1 + 8 + 2

// holdWaitFlagExhausted is bit 0 of a wait entry's flags byte: the member's deadline has run out,
// and the entry stays in the record marked so until the member is live again, dead, replaced or down by
// a later commit.
const holdWaitFlagExhausted = 0x01

// holdWaitNumbersBytes is what follows the member id in a wait entry: its incarnation, its
// down_since_epoch and the waited milliseconds. The on-disk golden pins it.
const holdWaitNumbersBytes = 3 * 8

// holdWaitMaxMemberBytes is the most a member id can be in a wait entry: its length is one byte.
const holdWaitMaxMemberBytes = 255

// holdWaitGrainMs is how much one restart charges a wait entry: the minute grain the record is
// written at, so a process that is gone a moment and one gone an hour cost the same.
const holdWaitGrainMs int64 = 60_000

// HoldWaitRestartCharge is holdWaitGrainMs as a duration: how much nearer its deadline each restart
// of a waiting node brings the wait. The harness's loss rule reads it.
const HoldWaitRestartCharge = time.Duration(holdWaitGrainMs) * time.Millisecond

// holdWaitWriteEvery is how often a running wait's waited_ms is written to the record.
const holdWaitWriteEvery = time.Minute

// HoldFacts is the one hold facts record a node keeps on its own disk: the covered epoch and the
// members this node is waiting for. It is one node-block key, never per pair, per database or per
// bucket.
type HoldFacts struct {
	// CoveredEpoch is K, the highest committed epoch at which this node had nothing held, nothing
	// behind and nothing seeding.
	CoveredEpoch int64
	// Waits is one entry per member this node is waiting for.
	Waits []HoldWait
}

// HoldWait is one member this node waits for, with how long it has waited so far. It is kept per
// member, not per pair.
type HoldWait struct {
	// Member is the waited-for member's id.
	Member string
	// Incarnation is the member's incarnation the wait was for.
	Incarnation int64
	// DownSinceEpoch is the epoch of the down commit the wait is for. A restarted node goes on with the
	// wait only while the member is still down by that commit. 0 names no commit.
	DownSinceEpoch int64
	// WaitedMs is how long this node has waited for the member so far.
	WaitedMs int64
	// Exhausted marks an entry whose deadline has run out. It stays in the record until the member
	// is live again, dead, replaced or down by a later commit, so a restart does not start the wait again.
	Exhausted bool
}

// HoldFactsStore is where a node keeps its one hold facts record. Load reads it at boot,
// before the first hold opens, and Save replaces it; nil keeps the facts in memory only.
type HoldFactsStore interface {
	Load() (HoldFacts, error)
	Save(HoldFacts) error
}

// kvHoldFactsStore is the HoldFactsStore over a node's store, written only at FeatureHoldFacts's
// level so a build of the previous release can still reopen the directory before finalize.
type kvHoldFactsStore struct {
	kv             storage.KV
	clusterVersion func() uint8
}

// NewHoldFactsStore returns the node's hold facts store over kv, gated by clusterVersion.
func NewHoldFactsStore(kv storage.KV, clusterVersion func() uint8) HoldFactsStore {
	return kvHoldFactsStore{kv: kv, clusterVersion: clusterVersion}
}

// Load reads the node's hold facts record through LoadHoldFacts.
func (s kvHoldFactsStore) Load() (HoldFacts, error) { return LoadHoldFacts(s.kv) }

// Save replaces the node's hold facts record through SaveHoldFacts, which writes nothing below
// FeatureHoldFacts's level or when clusterVersion is nil.
func (s kvHoldFactsStore) Save(facts HoldFacts) error {
	return SaveHoldFacts(s.kv, facts, s.clusterVersion)
}

// HoldFactsKey is the one node-block key of the hold facts record: [0xFFFF][0 x 8][0x10].
func HoldFactsKey() []byte {
	return storage.NodeKey(storage.NSHoldFacts)
}

// EncodeHoldFacts writes the hold facts record: version, header flags, covered epoch, wait count
// and one entry per wait (flags, member length, member id, incarnation, down_since_epoch, waited
// milliseconds). It refuses a value it would truncate or store as negative, so an accepted record re-encodes to
// itself.
func EncodeHoldFacts(facts HoldFacts) ([]byte, error) {
	if facts.CoveredEpoch < 0 {
		return nil, fmt.Errorf("hold facts: covered epoch %d is negative", facts.CoveredEpoch)
	}
	if len(facts.Waits) > 1<<16-1 {
		return nil, fmt.Errorf("hold facts: %d waits do not fit the 16-bit wait count", len(facts.Waits))
	}
	out := make([]byte, 0, holdFactsHeaderBytes+len(facts.Waits)*(2+holdWaitNumbersBytes+16))
	out = append(out, holdFactsRecordVersion, 0)
	out = binary.BigEndian.AppendUint64(out, uint64(facts.CoveredEpoch))
	out = binary.BigEndian.AppendUint16(out, uint16(len(facts.Waits)))
	for _, wait := range facts.Waits {
		if len(wait.Member) == 0 {
			return nil, fmt.Errorf("hold facts: wait entry has an empty member id")
		}
		if len(wait.Member) > holdWaitMaxMemberBytes {
			return nil, fmt.Errorf("hold facts: member id of %d bytes does not fit its 1-byte length. Node ids are limited to %d bytes; rename the node", len(wait.Member), holdWaitMaxMemberBytes)
		}
		if wait.Incarnation < 0 {
			return nil, fmt.Errorf("hold facts: member %q has incarnation %d, which is negative", wait.Member, wait.Incarnation)
		}
		if wait.DownSinceEpoch < 0 {
			return nil, fmt.Errorf("hold facts: member %q is down since epoch %d, which is negative", wait.Member, wait.DownSinceEpoch)
		}
		if wait.WaitedMs < 0 {
			return nil, fmt.Errorf("hold facts: member %q has waited %d ms, which is negative", wait.Member, wait.WaitedMs)
		}
		var flags byte
		if wait.Exhausted {
			flags = holdWaitFlagExhausted
		}
		out = append(out, flags, byte(len(wait.Member)))
		out = append(out, wait.Member...)
		out = binary.BigEndian.AppendUint64(out, uint64(wait.Incarnation))
		out = binary.BigEndian.AppendUint64(out, uint64(wait.DownSinceEpoch))
		out = binary.BigEndian.AppendUint64(out, uint64(wait.WaitedMs))
	}
	return out, nil
}

// DecodeHoldFacts reads a record written by EncodeHoldFacts. It refuses an unknown version, a
// non-zero header flag, an unknown wait flag, a negative number, a short record and trailing bytes,
// so every accepted value re-encodes to the same bytes.
func DecodeHoldFacts(raw []byte) (HoldFacts, error) {
	if len(raw) < holdFactsHeaderBytes {
		return HoldFacts{}, fmt.Errorf("hold facts: %d bytes is shorter than the %d-byte header", len(raw), holdFactsHeaderBytes)
	}
	if raw[0] != holdFactsRecordVersion {
		return HoldFacts{}, fmt.Errorf("hold facts: version %d is not the supported %d", raw[0], holdFactsRecordVersion)
	}
	if raw[1] != 0 {
		return HoldFacts{}, fmt.Errorf("hold facts: header flags %#02x are not 0", raw[1])
	}
	covered := int64(binary.BigEndian.Uint64(raw[2:10]))
	if covered < 0 {
		return HoldFacts{}, fmt.Errorf("hold facts: covered epoch %d is negative", covered)
	}
	count := int(binary.BigEndian.Uint16(raw[10:12]))
	facts := HoldFacts{CoveredEpoch: covered}
	if count > 0 {
		facts.Waits = make([]HoldWait, 0, count)
	}
	pos := holdFactsHeaderBytes
	for index := 0; index < count; index++ {
		if len(raw)-pos < 2 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d is shorter than its header", index)
		}
		flags, memberLen := raw[pos], int(raw[pos+1])
		pos += 2
		if flags&^holdWaitFlagExhausted != 0 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d has unknown flags %#02x", index, flags)
		}
		if memberLen == 0 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d has an empty member id", index)
		}
		if len(raw)-pos < memberLen+holdWaitNumbersBytes {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d runs past the %d-byte record", index, len(raw))
		}
		member := string(raw[pos : pos+memberLen])
		pos += memberLen
		incarnation := int64(binary.BigEndian.Uint64(raw[pos : pos+8]))
		downSince := int64(binary.BigEndian.Uint64(raw[pos+8 : pos+16]))
		waited := int64(binary.BigEndian.Uint64(raw[pos+16 : pos+24]))
		pos += holdWaitNumbersBytes
		if incarnation < 0 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d for member %q has incarnation %d, which is negative", index, member, incarnation)
		}
		if downSince < 0 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d for member %q is down since epoch %d, which is negative", index, member, downSince)
		}
		if waited < 0 {
			return HoldFacts{}, fmt.Errorf("hold facts: wait %d for member %q has waited %d ms, which is negative", index, member, waited)
		}
		facts.Waits = append(facts.Waits, HoldWait{
			Member: member, Incarnation: incarnation, DownSinceEpoch: downSince, WaitedMs: waited,
			Exhausted: flags&holdWaitFlagExhausted != 0,
		})
	}
	if pos != len(raw) {
		return HoldFacts{}, fmt.Errorf("hold facts: %d trailing bytes after %d waits", len(raw)-pos, count)
	}
	return facts, nil
}

// LoadHoldFacts reads the node's hold facts record at boot, before the first hold opens. An absent
// record is the zero HoldFacts; a damaged record is an error, so the node refuses rather than guess
// its covered epoch.
func LoadHoldFacts(kv storage.KV) (HoldFacts, error) {
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	raw, err := snapshot.Get(HoldFactsKey())
	if errors.Is(err, storage.ErrKeyNotFound) {
		return HoldFacts{}, nil
	}
	if err != nil {
		return HoldFacts{}, fmt.Errorf("reading the hold facts record: %w", err)
	}
	facts, err := DecodeHoldFacts(raw)
	if err != nil {
		return HoldFacts{}, fmt.Errorf("decoding the hold facts record: %w", err)
	}
	return facts, nil
}

// SaveHoldFacts writes the node's hold facts record under HoldFactsKey and syncs it. It writes
// nothing when clusterVersion is nil or below FeatureHoldFacts, so a build of the previous release
// can still reopen the directory before the finalize commit.
func SaveHoldFacts(kv storage.KV, facts HoldFacts, clusterVersion func() uint8) error {
	if clusterVersion == nil || cluster.RequireFeature(clusterVersion(), cluster.FeatureHoldFacts) != nil {
		return nil
	}
	raw, err := EncodeHoldFacts(facts)
	if err != nil {
		return fmt.Errorf("encoding the hold facts record: %w", err)
	}
	batch := kv.NewBatch()
	defer batch.Discard()
	if err := batch.Set(HoldFactsKey(), raw); err != nil {
		return fmt.Errorf("writing the hold facts record: %w", err)
	}
	if err := batch.Commit(true); err != nil {
		return fmt.Errorf("committing the hold facts record: %w", err)
	}
	return nil
}
