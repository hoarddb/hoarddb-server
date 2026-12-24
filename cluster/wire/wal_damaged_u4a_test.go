package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

const (
	defaultOpeningPhrase     = "If this host lost power or its kernel crashed"
	witnessOpeningPhrase     = "This node's store recorded that the log was durable through sequence"
	belowNewestOpeningPhrase = "This segment was synced to disk before the node moved on to the next one"
)

// damagedAfterSkipNodeDir builds a stopped single-node directory whose log has
// a recorded skip {L, W} after its last good entry L, then three whole entries
// W+1..W+3 in the newest segment with its first frame damaged. floorFor maps W
// to the sync marker's floor, so the store's witness is floor-1.
func damagedAfterSkipNodeDir(t *testing.T, floorFor func(W uint64) uint64) (dir, segment string, offset int64, lastGood, chainFloor uint64) {
	t.Helper()
	dir = t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "skip-base")
	lastGood = node.wal.LastSequence()
	if lastGood == 0 {
		t.Fatal("SCENARIO NOT REACHED: the node wrote no log entry")
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node before writing the skip: %v", err)
	}

	wal, err := storage.OpenWAL(filepath.Join(dir, "wal"), nil)
	if err != nil {
		t.Fatalf("opening the log to record the skip: %v", err)
	}
	chainFloor = lastGood + 10
	moved, err := wal.FastForward(chainFloor)
	if err != nil {
		_ = wal.Close()
		t.Fatalf("FastForward(%d): %v", chainFloor, err)
	}
	if !moved {
		_ = wal.Close()
		t.Fatalf("FastForward(%d) did not record a skip above %d", chainFloor, lastGood)
	}
	for i := 0; i < 3; i++ {
		seq, err := wal.Append("bucket", storage.OpInsert, []byte(fmt.Sprintf("post-skip-%d", i)), bytes.Repeat([]byte{'p'}, 64))
		if err != nil {
			_ = wal.Close()
			t.Fatalf("appending post-skip entry %d: %v", i, err)
		}
		if want := chainFloor + uint64(i) + 1; seq != want {
			_ = wal.Close()
			t.Fatalf("post-skip append %d got sequence %d, want %d", i, seq, want)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("closing the log after the post-skip entries: %v", err)
	}
	rewriteVouchedFloor(t, filepath.Join(dir, "badger"), floorFor(chainFloor))

	segments := witnessWALSegments(t, dir)
	newest := segments[len(segments)-1]
	raw, err := os.ReadFile(newest)
	if err != nil {
		t.Fatalf("reading %s: %v", newest, err)
	}
	offsets := plainEntryOffsets(t, raw)
	if len(offsets) != 3 {
		t.Fatalf("SCENARIO NOT REACHED: the post-skip segment holds %d entries, want 3", len(offsets))
	}
	raw[offsets[0]+20] ^= 0xff
	if err := os.WriteFile(newest, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged post-skip segment: %v", err)
	}
	return dir, filepath.Base(newest), int64(offsets[0]), lastGood, chainFloor
}

// damagedBelowNewestNodeDir builds a stopped single-node directory with a
// whole empty newest segment above a segment whose middle entry is damaged.
func damagedBelowNewestNodeDir(t *testing.T) (dir, segment string, offset int64) {
	t.Helper()
	dir = t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "below-newest-base")
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node before writing the lower segment: %v", err)
	}
	walDir := filepath.Join(dir, "wal")
	wal, err := storage.OpenWAL(walDir, nil)
	if err != nil {
		t.Fatalf("opening the log to write the lower segment: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := wal.Append("bucket", storage.OpInsert, []byte(fmt.Sprintf("lower-%d", i)), bytes.Repeat([]byte{'l'}, 64)); err != nil {
			_ = wal.Close()
			t.Fatalf("appending lower entry %d: %v", i, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("closing the log after the lower segment: %v", err)
	}
	empty, err := storage.OpenWAL(walDir, nil)
	if err != nil {
		t.Fatalf("opening the log to leave an empty newest segment: %v", err)
	}
	if err := empty.Close(); err != nil {
		t.Fatalf("closing the empty newest segment: %v", err)
	}
	rewriteVouchedFloor(t, filepath.Join(dir, "badger"), 1_000_000)

	segments := witnessWALSegments(t, dir)
	if len(segments) < 2 {
		t.Fatalf("SCENARIO NOT REACHED: the log has %d segments, want a lower one and an empty newest", len(segments))
	}
	lower := segments[len(segments)-2]
	raw, err := os.ReadFile(lower)
	if err != nil {
		t.Fatalf("reading %s: %v", lower, err)
	}
	offsets := plainEntryOffsets(t, raw)
	if len(offsets) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: the lower segment holds %d entries, want at least 3", len(offsets))
	}
	raw[offsets[1]+20] ^= 0xff
	if err := os.WriteFile(lower, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged lower segment: %v", err)
	}
	return dir, filepath.Base(lower), int64(offsets[1])
}

// rewriteVouchedFloor replaces both valid slots of the sync marker with the
// same version and the given log floor, preserving the marker file's format.
func rewriteVouchedFloor(t *testing.T, storeDir string, floor uint64) {
	t.Helper()
	path := filepath.Join(storeDir, "VOUCHED")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the sync marker %s: %v", path, err)
	}
	if len(raw) != 2*vouchedSlotSizeForTest {
		t.Fatalf("SCENARIO NOT REACHED: sync marker %s is %d bytes, want %d", path, len(raw), 2*vouchedSlotSizeForTest)
	}
	table := crc32.MakeTable(crc32.Castagnoli)
	decode := func(slot []byte) (sequence, version uint64, ok bool) {
		if string(slot[:8]) != "hdbvouch" || binary.BigEndian.Uint32(slot[8:12]) != 2 {
			return 0, 0, false
		}
		stored := binary.BigEndian.Uint32(slot[36:40])
		if crc32.Checksum(slot[:36], table) != stored {
			return 0, 0, false
		}
		return binary.BigEndian.Uint64(slot[12:20]), binary.BigEndian.Uint64(slot[20:28]), true
	}
	var version uint64
	bestSequence := uint64(0)
	for slot := 0; slot < 2; slot++ {
		start := slot * vouchedSlotSizeForTest
		sequence, slotVersion, ok := decode(raw[start : start+40])
		if ok && sequence >= bestSequence {
			bestSequence, version = sequence, slotVersion
		}
	}
	if bestSequence == 0 {
		t.Fatalf("SCENARIO NOT REACHED: sync marker %s holds no whole slot", path)
	}
	encode := func(sequence uint64) []byte {
		slot := make([]byte, vouchedSlotSizeForTest)
		copy(slot, "hdbvouch")
		binary.BigEndian.PutUint32(slot[8:], 2)
		binary.BigEndian.PutUint64(slot[12:], sequence)
		binary.BigEndian.PutUint64(slot[20:], version)
		binary.BigEndian.PutUint64(slot[28:], floor)
		binary.BigEndian.PutUint32(slot[36:], crc32.Checksum(slot[:36], table))
		return slot
	}
	out := append(encode(1), encode(0)...)
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatalf("writing the sync marker %s: %v", path, err)
	}
}

const vouchedSlotSizeForTest = 4096

// TestWALDamagedOpeningNeedsAWitnessAboveTheChainFloor: the witness sentence
// opens the advice only when the store's witness is above max(LastGoodSeq,
// ChainFloor); a witness equal to the chain floor still gives the default
// sentence, and BelowNewest wins over any witness. Break: compare witness >
// LastGoodSeq without the chain floor.
func TestWALDamagedOpeningNeedsAWitnessAboveTheChainFloor(t *testing.T) {
	cases := []struct {
		name      string
		floorFor  func(W uint64) uint64
		witnessed bool
	}{
		{"no witness", func(uint64) uint64 { return 1 }, false},
		{"witness above both", func(W uint64) uint64 { return W + 2 }, true},
		{"witness above LastGoodSeq and at the chain floor", func(W uint64) uint64 { return W + 1 }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, segment, offset, lastGood, chainFloor := damagedAfterSkipNodeDir(t, tc.floorFor)
			node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
			if err == nil {
				_ = node.Close()
				t.Fatal("the node opened on a damaged first group after a skip")
			}
			requireWALDamageRefusal(t, err, dir, segment, offset, false, false, true)
			var damaged *storage.WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("the refusal does not wrap *storage.WALDamagedError: %v", err)
			}
			if damaged.LastGoodSeq != lastGood || damaged.ChainFloor != chainFloor {
				t.Fatalf("damage = last good %d chain floor %d, want last good %d chain floor %d",
					damaged.LastGoodSeq, damaged.ChainFloor, lastGood, chainFloor)
			}
			if tc.witnessed {
				want := fmt.Sprintf("through sequence %d", chainFloor+1)
				if !strings.Contains(err.Error(), witnessOpeningPhrase) || !strings.Contains(err.Error(), want) {
					t.Errorf("advice lacks the witness sentence %q: %v", want, err)
				}
				if strings.Contains(err.Error(), defaultOpeningPhrase) {
					t.Errorf("advice carries the default sentence beside the witness sentence: %v", err)
				}
				return
			}
			if strings.Contains(err.Error(), witnessOpeningPhrase) {
				t.Errorf("advice carries the witness sentence where the default is required: %v", err)
			}
			if !strings.Contains(err.Error(), defaultOpeningPhrase) {
				t.Errorf("advice lacks the default sentence: %v", err)
			}
		})
	}
	t.Run("BelowNewest with any witness", func(t *testing.T) {
		dir, segment, offset := damagedBelowNewestNodeDir(t)
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
		if err == nil {
			_ = node.Close()
			t.Fatal("the node opened on damage below the newest segment")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, false, false, true)
		var damaged *storage.WALDamagedError
		if !errors.As(err, &damaged) {
			t.Fatalf("the refusal does not wrap *storage.WALDamagedError: %v", err)
		}
		if !damaged.BelowNewest {
			t.Fatalf("damaged.BelowNewest = false, want true")
		}
		if !strings.Contains(err.Error(), belowNewestOpeningPhrase) {
			t.Errorf("advice lacks the below-newest sentence: %v", err)
		}
		if strings.Contains(err.Error(), witnessOpeningPhrase) || strings.Contains(err.Error(), defaultOpeningPhrase) {
			t.Errorf("below-newest damage carries another opening sentence: %v", err)
		}
	})
}
