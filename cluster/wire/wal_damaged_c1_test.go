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

// TestRingNodeStartsOnARepairedLog: a single ring node with real inserts
// refuses to start on a damaged middle entry, the printed repair runs, the
// node starts, every document whose log entry lies below the damage reads
// back, and the next log sequence is above the repair's skip end.
func TestRingNodeStartsOnARepairedLog(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("OpenNode(%s): %v", dir, err)
	}
	u30iSchema(t, node)
	type userDoc struct {
		id   string
		name string
		seq  uint64
	}
	docs := make([]userDoc, 0, 6)
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("repaired-%d", i)
		name := fmt.Sprintf("Ada %d", i)
		if _, err := node.Insert(ctx, u30iDB, "User", u30iUser(id, name, int32(30+i))); err != nil {
			_ = node.Close()
			t.Fatalf("inserting %s: %v", id, err)
		}
		docs = append(docs, userDoc{id: id, name: name, seq: node.wal.LastSequence()})
	}
	damagedDoc := docs[len(docs)/2]
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}

	segmentPath, offset := damageWALEntryWithSequence(t, dir, damagedDoc.seq)
	segment := filepath.Base(segmentPath)
	refusedNode, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err == nil {
		_ = refusedNode.Close()
		t.Fatal("the node opened on a damaged middle log entry")
	}
	var damaged *storage.WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenNode error = %v (%T), want *storage.WALDamagedError", err, err)
	}
	if damaged.Segment != segment || damaged.Offset != int64(offset) {
		t.Fatalf("WALDamagedError = %s at offset %d, want %s at offset %d", damaged.Segment, damaged.Offset, segment, offset)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("hoarddb-server -repair-log %s:%d", segment, offset)) {
		t.Fatalf("the refusal does not name the repair command for %s:%d:\n%v", segment, offset, err)
	}

	var listing bytes.Buffer
	repair, err := storage.RepairWAL(filepath.Join(dir, "wal"), nil, storage.RepairRequest{
		Segment: segment,
		Offset:  int64(offset),
		Output:  &listing,
	})
	if err != nil {
		t.Fatalf("RepairWAL(%s:%d): %v", segment, offset, err)
	}
	belowDamage := 0
	for _, doc := range docs {
		if doc.seq <= repair.LastGoodSeq {
			belowDamage++
		}
	}
	if belowDamage == 0 {
		t.Fatalf("SCENARIO NOT REACHED: no inserted document lies below the damaged entry (last good sequence %d, docs %+v)", repair.LastGoodSeq, docs)
	}

	restarted, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("starting the node after repairing %s:%d: %v", segment, offset, err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	for _, doc := range docs {
		if doc.seq > repair.LastGoodSeq {
			continue
		}
		got, err := restarted.Get(ctx, u30iDB, "User", doc.id)
		if err != nil {
			t.Fatalf("reading back %s (log sequence %d, below the damage): %v", doc.id, doc.seq, err)
		}
		if name := u30iString(t, got, "Name"); name != doc.name {
			t.Fatalf("%s reads back with Name %q, want %q", doc.id, name, doc.name)
		}
	}
	if _, err := restarted.Insert(ctx, u30iDB, "User", u30iUser("after-repair", "Grace", 41)); err != nil {
		t.Fatalf("inserting after the repair: %v", err)
	}
	next := restarted.wal.LastSequence()
	if next <= repair.SkipThrough {
		t.Fatalf("the next log sequence is %d, not above the repair's skip end %d", next, repair.SkipThrough)
	}
}

// damageWALEntryWithSequence flips one byte inside the body of the plain format-2
// WAL entry carrying seq in the highest segment under dir/wal, leaving whole
// entries after it, and returns the segment path and the damaged offset.
func damageWALEntryWithSequence(t *testing.T, dir string, seq uint64) (string, int) {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil {
		t.Fatalf("listing WAL segments under %s: %v", filepath.Join(dir, "wal"), err)
	}
	if len(segments) == 0 {
		t.Fatalf("no WAL segments under %s", filepath.Join(dir, "wal"))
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
	for index, offset := range offsets {
		if offset+16 > len(raw) || offset+20 >= len(raw) {
			continue
		}
		if binary.BigEndian.Uint64(raw[offset+8:offset+16]) != seq || index+1 >= len(offsets) {
			continue
		}
		damaged := append([]byte(nil), raw...)
		damaged[offset+20] ^= 0xff
		if err := os.WriteFile(path, damaged, 0o600); err != nil {
			t.Fatalf("writing the damaged segment %s: %v", path, err)
		}
		return path, offset
	}
	t.Fatalf("no whole entry with sequence %d and a whole entry after it in %s", seq, path)
	return "", 0
}
