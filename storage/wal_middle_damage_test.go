package storage

import (
	"fmt"
	"os"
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
	for _, want := range []string{
		fmt.Sprintf("the entry at offset %d failed its checksum", damaged),
		path,
		"entries after the damage cannot be trusted",
		"restore the log from a replica or a backup",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}
