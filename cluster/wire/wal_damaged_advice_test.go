package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestRingNodeRefusesToStartOnADamagedMiddleEntryWithTheRepairCommand: a ring node whose active
// log segment is damaged in the middle refuses to start with a RingStoreRefusal carrying the
// WALDamagedError and the advice for what the node is. A single node is told how to keep the
// ring directory or discard with -repair-log; a cluster member keeps the directory and never is
// told to put back a copy of it; the first-start check (an empty store beside the log) gives the
// same refusal. Break: drop the WALDamagedError case from ringRefusalWithAdvice.
func TestRingNodeRefusesToStartOnADamagedMiddleEntryWithTheRepairCommand(t *testing.T) {
	t.Run("single node", func(t *testing.T) {
		dir := t.TempDir()
		runRingNodeWithWholeLogEntries(t, dir)
		segment, offset := damageRingActiveWALMiddle(t, dir)
		before := walSegmentImages(t, dir)
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
		if err == nil {
			_ = node.Close() // the open was to be refused; the failure below is the result
			t.Fatal("the node opened on a damaged middle log entry")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, false, false, true)
		requireWALSegmentImagesUnchanged(t, dir, before)
	})
	t.Run("cluster.enabled member", func(t *testing.T) {
		dir := t.TempDir()
		runRingNodeWithWholeLogEntries(t, dir)
		segment, offset := damageRingActiveWALMiddle(t, dir)
		before := walSegmentImages(t, dir)
		cfg := nodeConfigFor(t, dir, true)
		cfg.Cluster.Join = true // a member whose seed list names another node
		node, err := OpenNode(context.Background(), cfg)
		if err == nil {
			_ = node.Close() // the open was to be refused; the failure below is the result
			t.Fatal("the cluster member opened on a damaged middle log entry")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, true, false, true)
		if strings.Contains(err.Error(), "put back a copy") {
			t.Errorf("a cluster member is told to put back a copy: %v", err)
		}
		requireWALSegmentImagesUnchanged(t, dir, before)
	})
	t.Run("first start after the store is moved aside", func(t *testing.T) {
		dir := t.TempDir()
		runRingNodeWithWholeLogEntries(t, dir)
		segment, offset := damageRingActiveWALMiddle(t, dir)
		before := walSegmentImages(t, dir)
		if err := os.Rename(filepath.Join(dir, "badger"), filepath.Join(t.TempDir(), "badger")); err != nil {
			t.Fatalf("moving the store aside: %v", err)
		}
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
		if err == nil {
			_ = node.Close() // the open was to be refused; the failure below is the result
			t.Fatal("the first-start check opened on a damaged middle log entry")
		}
		if !strings.Contains(err.Error(), "opening Badger in "+dir) {
			t.Fatalf("the refusal did not come through the store's first-start check: %v", err)
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, false, false, true)
		if _, statErr := os.Stat(filepath.Join(dir, "badger")); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("the refused first start created the store directory (%v)", statErr)
		}
		requireWALSegmentImagesUnchanged(t, dir, before)
	})
	t.Run("cluster member whose seed list names nobody else", func(t *testing.T) {
		dir := t.TempDir()
		runRingNodeWithWholeLogEntries(t, dir)
		segment, offset := damageRingActiveWALMiddle(t, dir)
		node, err := OpenNode(context.Background(), nodeConfigFor(t, dir, true))
		if err == nil {
			_ = node.Close() // the open was to be refused; the failure below is the result
			t.Fatal("the lone cluster member opened on a damaged middle log entry")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, true, true, true)
	})
	t.Run("first start as a cluster member prints no command", func(t *testing.T) {
		dir := t.TempDir()
		runRingNodeWithWholeLogEntries(t, dir)
		segment, offset := damageRingActiveWALMiddle(t, dir)
		if err := os.Rename(filepath.Join(dir, "badger"), filepath.Join(t.TempDir(), "badger")); err != nil {
			t.Fatalf("moving the store aside: %v", err)
		}
		cfg := nodeConfigFor(t, dir, true)
		cfg.Cluster.Join = true
		node, err := OpenNode(context.Background(), cfg)
		if err == nil {
			_ = node.Close()
			t.Fatal("the cluster member first-start check opened on a damaged middle log entry")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, true, false, false)
	})
	t.Run("witness after a skip at the chain floor uses the default sentence", func(t *testing.T) {
		dir, segment, offset, _, chainFloor := damagedAfterSkipNodeDir(t, func(W uint64) uint64 { return W + 1 })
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
		if damaged.LastGoodSeq >= chainFloor || damaged.ChainFloor != chainFloor {
			t.Fatalf("damage = last good %d chain floor %d, want last good below the chain floor %d", damaged.LastGoodSeq, damaged.ChainFloor, chainFloor)
		}
		if strings.Contains(err.Error(), witnessOpeningPhrase) {
			t.Errorf("witness at the chain floor printed the witness sentence: %v", err)
		}
		if !strings.Contains(err.Error(), defaultOpeningPhrase) {
			t.Errorf("witness at the chain floor did not print the default sentence: %v", err)
		}
	})
	t.Run("witness after a skip above the chain floor uses the witness sentence", func(t *testing.T) {
		dir, segment, offset, _, chainFloor := damagedAfterSkipNodeDir(t, func(W uint64) uint64 { return W + 2 })
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
		if err == nil {
			_ = node.Close()
			t.Fatal("the node opened on a damaged first group after a skip")
		}
		requireWALDamageRefusal(t, err, dir, segment, offset, false, false, true)
		if strings.Contains(err.Error(), defaultOpeningPhrase) {
			t.Errorf("witness above the chain floor printed the default sentence: %v", err)
		}
		want := fmt.Sprintf("through sequence %d", chainFloor+1)
		if !strings.Contains(err.Error(), witnessOpeningPhrase) || !strings.Contains(err.Error(), want) {
			t.Errorf("witness above the chain floor did not print the witness sentence through %d: %v", chainFloor+1, err)
		}
	})
	t.Run("damage below the newest segment uses the below-newest sentence", func(t *testing.T) {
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
			t.Errorf("damaged.BelowNewest = false, want true")
		}
		if !strings.Contains(err.Error(), belowNewestOpeningPhrase) {
			t.Errorf("damage below the newest did not print the below-newest sentence: %v", err)
		}
	})
}

// runRingNodeWithWholeLogEntries runs a single ring node in dir until its log has at least five
// whole entries, then closes it cleanly.
func runRingNodeWithWholeLogEntries(t *testing.T, dir string) {
	t.Helper()
	node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("OpenNode(%s): %v", dir, err)
	}
	u30iSchema(t, node)
	for i := 0; node.wal.LastSequence() < 5 && i < 20; i++ {
		if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser(fmt.Sprintf("u%d", i), "Ada", int32(i))); err != nil {
			_ = node.Close()
			t.Fatalf("inserting u%d: %v", i, err)
		}
	}
	if last := node.wal.LastSequence(); last < 5 {
		_ = node.Close()
		t.Fatalf("the log ends at sequence %d, want at least 5 entries", last)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
}

// damageRingActiveWALMiddle flips one byte of the second whole entry of the highest plain WAL
// segment, leaving whole entries after it, and returns the segment's name and the damaged offset.
func damageRingActiveWALMiddle(t *testing.T, dir string) (string, int64) {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("no WAL segments under %s (%v)", filepath.Join(dir, "wal"), err)
	}
	sort.Strings(segments)
	path := segments[len(segments)-1]
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if !storage.IsPlainWALSegmentHeader(raw) {
		t.Fatalf("SCENARIO NOT REACHED: %s is not a plain segment with a header", path)
	}
	offsets := plainEntryOffsets(t, raw)
	if len(offsets) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: %s holds %d entries, want a middle one with whole entries after it", path, len(offsets))
	}
	damaged := append([]byte(nil), raw...)
	damaged[offsets[1]+20] ^= 0xff // inside the second entry's body, so its checksum fails
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatalf("writing the damaged segment %s: %v", path, err)
	}
	return filepath.Base(path), int64(offsets[1])
}

// plainEntryOffsets walks the plain frames of raw and returns each entry's offset.
func plainEntryOffsets(t *testing.T, raw []byte) []int {
	t.Helper()
	var offsets []int
	pos := 24
	if raw[6]&0x04 != 0 { // segment format 3
		pos = storage.WALSegmentHeaderLen
	}
	for pos+8 <= len(raw) {
		length := int(uint32(binary.BigEndian.Uint64(raw[pos:])))
		if length == 0 || pos+8+length > len(raw) {
			break
		}
		offsets = append(offsets, pos)
		pos += 8 + length
	}
	return offsets
}

// walSegmentImages returns every WAL segment's bytes under dir.
func walSegmentImages(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil {
		t.Fatalf("listing WAL segments under %s: %v", dir, err)
	}
	images := make(map[string][]byte, len(segments))
	for _, path := range segments {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		images[filepath.Base(path)] = raw
	}
	return images
}

// requireWALSegmentImagesUnchanged fails when a refused open changed any segment or created one.
func requireWALSegmentImagesUnchanged(t *testing.T, dir string, before map[string][]byte) {
	t.Helper()
	after := walSegmentImages(t, dir)
	if len(after) != len(before) {
		t.Errorf("the refused open left %d segments, want %d", len(after), len(before))
	}
	for name, want := range before {
		got, ok := after[name]
		if !ok {
			t.Errorf("the refused open removed %s", name)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("the refused open changed %s: %d bytes before, %d after", name, len(want), len(got))
		}
	}
	for name := range after {
		if _, ok := before[name]; !ok {
			t.Errorf("the refused open created %s", name)
		}
	}
}

// requireWALDamageRefusal fails unless err is a RingStoreRefusal wrapping a
// WALDamagedError for segment at offset, with the repair command appearing
// exactly once in the refusal when wantCommand is true and not at all when it
// is false.
func requireWALDamageRefusal(t *testing.T, err error, dir, segment string, offset int64, member, lone, wantCommand bool) {
	t.Helper()
	var refusal *RingStoreRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("OpenNode error = %v (%T), want a *RingStoreRefusal wrapping *storage.WALDamagedError", err, err)
	}
	var damaged *storage.WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("the refusal %v (%T) does not wrap *storage.WALDamagedError", err, err)
	}
	if damaged.Segment != segment || damaged.Offset != offset {
		t.Errorf("WALDamagedError = %s at offset %d, want %s at offset %d", damaged.Segment, damaged.Offset, segment, offset)
	}
	command := fmt.Sprintf("hoarddb-server -repair-log %s:%d", segment, offset)
	count := strings.Count(err.Error(), command)
	if wantCommand && count != 1 {
		t.Errorf("the refusal carries the repair command %d times, want once:\n%v", count, err)
	}
	if !wantCommand && count != 0 {
		t.Errorf("the refusal carries the repair command %d times, want none:\n%v", count, err)
	}
	if wantCommand && !strings.Contains(err.Error(), "\n    "+command+"\n") {
		t.Errorf("the refusal does not carry the repair command on its own line:\n%v", err)
	}
	if !strings.Contains(err.Error(), "WAL segment "+segment+" is damaged in its middle") {
		t.Errorf("the refusal does not carry the WAL damage text:\n%v", err)
	}
	if member && strings.Contains(refusal.Advice, "put back a copy of "+dir) {
		t.Errorf("a cluster member is told to put back a copy of its ring directory: %q", refusal.Advice)
	}
	if !member && wantCommand && !strings.Contains(refusal.Advice, "put back a copy of "+dir) {
		t.Errorf("a single node is not told to keep a copy of its ring directory: %q", refusal.Advice)
	}
	_ = lone
}
