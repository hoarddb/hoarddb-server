package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestWALReplayRefusesADamagedMiddleEntryWithTheWayOut: a flipped byte in an
// entry that has good entries after it is damage, not a torn tail. The refusal
// must name the segment file and offset and say what the operator does next.
// BUG-1110.
func TestWALReplayRefusesADamagedMiddleEntryWithTheWayOut(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		name := "plain"
		if keyed {
			name = "sealed"
		}
		t.Run(name, func(t *testing.T) { refusesDamagedMiddleEntry(t, keyed) })
	}
}

func refusesDamagedMiddleEntry(t *testing.T, keyed bool) {
	var keys WALKeySource
	if keyed {
		keys = newSealedTestKeySource(t)
	}
	dir := t.TempDir()
	segments := writeSegmentedLog(t, dir, keys, 2)
	raw := append([]byte(nil), segments[0]...)
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) < 3 {
		t.Fatalf("need at least 3 entries in segment 1, have %d", len(offsets))
	}
	damaged := offsets[1]
	raw[damaged+12] ^= 0xff // inside the body, so the checksum fails
	path := segmentFilePath(dir, 1)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged segment: %v", err)
	}

	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer closeWAL(t, w)
	cursor, err := w.OpenCursor(1)
	if err != nil {
		t.Fatalf("OpenCursor(1): %v", err)
	}
	_, _, err = w.ReadBatch(cursor, ^uint64(0), 1<<30)
	if err == nil {
		t.Fatal("ReadBatch over a damaged middle entry returned no error")
	}
	command := fmt.Sprintf("hoarddb-server -repair-log %s:%d", segmentFileName(1), damaged)
	lastGood := fmt.Sprintf("last good entry is sequence 1 at offset %d", offsets[0])
	for _, want := range []string{
		fmt.Sprintf("the entry at offset %d failed its checksum", damaged),
		path,
		"entries after the damage cannot be trusted",
		"do not put back an older copy of the log",
		lastGood,
		command,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	openedSegments := w.listSegments()
	if len(openedSegments) < 2 {
		t.Fatalf("the opened log lists %d segments, want one below the newest", len(openedSegments))
	}
	segmentInfo, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat %s: %v", path, statErr)
	}
	wantLater := len(openedSegments) - 1
	wantDiscard := segmentInfo.Size() - int64(damaged)
	for _, seg := range openedSegments[1:] {
		laterInfo, statErr := os.Stat(filepath.Join(dir, seg.name))
		if statErr != nil {
			t.Fatalf("stat later segment %s: %v", seg.name, statErr)
		}
		wantDiscard += laterInfo.Size()
	}
	checkDamage := func(reader string, readErr error) {
		t.Helper()
		var damagedErr *WALDamagedError
		if !errors.As(readErr, &damagedErr) {
			t.Errorf("%s error = %v (%T), want *WALDamagedError", reader, readErr, readErr)
			return
		}
		if damagedErr.Offset != int64(damaged) {
			t.Errorf("%s error Offset = %d, want %d", reader, damagedErr.Offset, damaged)
		}
		if damagedErr.LastGoodSeq != 1 || damagedErr.LastGoodOffset != int64(offsets[0]) {
			t.Errorf("%s error last good = sequence %d at offset %d, want sequence 1 at offset %d",
				reader, damagedErr.LastGoodSeq, damagedErr.LastGoodOffset, offsets[0])
		}
		if !damagedErr.BelowNewest {
			t.Errorf("%s BelowNewest = false, want true", reader)
		}
		if damagedErr.LaterSegments != wantLater {
			t.Errorf("%s LaterSegments = %d, want %d", reader, damagedErr.LaterSegments, wantLater)
		}
		if damagedErr.ChainFloor != w.chainFloor {
			t.Errorf("%s ChainFloor = %d, want %d", reader, damagedErr.ChainFloor, w.chainFloor)
		}
		if damagedErr.DiscardBytes != wantDiscard {
			t.Errorf("%s DiscardBytes = %d, want %d", reader, damagedErr.DiscardBytes, wantDiscard)
		}
		requireFoundByReader(t, damagedErr)
	}
	checkDamage("ReadBatch", err)
	// Restoring the log from a backup puts an older chain under the current store, and a log cannot
	// be copied from another node, so every node, members included, is given the repair (BUG-1265).
	// Moving a segment aside makes the next open start the log lower, and the sequences the old
	// process acknowledged are handed to new writes: a divergence the other nodes cannot detect.
	for _, forbidden := range []string{"move this segment", "later ones", "rebuild it from the other nodes", "restore the log", "backup", "replica"} {
		if strings.Contains(err.Error(), forbidden) {
			t.Errorf("error %q advises %q, which reuses acknowledged sequence numbers", err, forbidden)
		}
	}
	_, err = w.ReadFrom(1)
	if err == nil {
		t.Fatal("ReadFrom over a damaged middle entry in a lower segment returned no error")
	}
	checkDamage("ReadFrom", err)
	for _, want := range []string{
		fmt.Sprintf("entry at offset %d failed its checksum", damaged),
		"entries after the damage cannot be trusted",
		"do not put back an older copy of the log",
		lastGood,
		command,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ReadFrom error %q lacks %q", err, want)
		}
	}
	for _, forbidden := range []string{"move this segment", "later ones", "rebuild it from the other nodes", "restore the log", "backup", "replica"} {
		if strings.Contains(err.Error(), forbidden) {
			t.Errorf("ReadFrom error %q advises %q, which reuses acknowledged sequence numbers", err, forbidden)
		}
	}
}
