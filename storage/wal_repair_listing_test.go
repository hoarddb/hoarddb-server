package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeManyFrameLog writes a log of small entries over at least two segments,
// so a damage in segment 1's second entry makes the repair list well over a
// thousand discarded frames, and returns segment 1's entry offsets.
func writeManyFrameLog(t *testing.T, dir string) []int {
	t.Helper()
	w, err := OpenWALWithOptions(dir, nil, WALOptions{SegmentBytes: 64 << 10})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	var last uint64
	for i := 0; i < 2500; i++ {
		seq, err := w.AppendUnsyncedFrom("docs", OpInsert, []byte(fmt.Sprintf("k%05d", i)), []byte("v"), WALOrigin{Kind: WALOriginOwn})
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append %d: %v", i, err)
		}
		last = seq
	}
	if err := w.SyncThrough(last); err != nil {
		_ = w.Close()
		t.Fatalf("SyncThrough(%d): %v", last, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if listed := (&WAL{dir: dir}).listSegments(); len(listed) < 2 {
		t.Fatalf("the log holds %d segments, want at least 2", len(listed))
	}
	raw, err := os.ReadFile(segmentFilePath(dir, 1))
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, _ := entryOffsetsOf(t, raw)
	raw[offsets[1]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
		t.Fatalf("damaging segment 1: %v", err)
	}
	return offsets
}

// copyRepairLog copies the log in dir into a new ring directory and returns
// that ring directory and its log directory.
func copyRepairLog(t *testing.T, dir string) (string, string) {
	t.Helper()
	ringDir, copyDir := newRepairRingDir(t)
	if err := os.Remove(copyDir); err != nil {
		t.Fatalf("removing the empty copy directory: %v", err)
	}
	if err := os.Rename(u2CopyLogDir(t, dir), copyDir); err != nil {
		t.Fatalf("placing the copied log: %v", err)
	}
	return ringDir, copyDir
}

// largestWriteRecorder records every write and the largest one.
type largestWriteRecorder struct {
	bytes.Buffer
	writes  int
	largest int
}

func (r *largestWriteRecorder) Write(p []byte) (int, error) {
	r.writes++
	r.largest = max(r.largest, len(p))
	return r.Buffer.Write(p)
}

// TestWALRepairListingIsStreamedAndCounted: the list of discarded entries can
// be far larger than the damaged segment, so the repair counts it in the free
// space it asks for before it creates anything, writes it as it is produced
// rather than building it whole in memory, and keeps only a bounded number of
// frames in its result. Break by dropping the listing from the free-space
// check (the repair then goes ahead with half the room it needs), or by
// joining the listing into one string (the output then sees one write of the
// whole listing, and the result holds every frame).
func TestWALRepairListingIsStreamedAndCounted(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	offsets := writeManyFrameLog(t, dir)
	_, measureDir := copyRepairLog(t, dir)
	var measured bytes.Buffer
	if _, err := RepairWAL(measureDir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1]), Output: &measured}); err != nil {
		t.Fatalf("RepairWAL on the copy: %v", err)
	}
	listingBytes := uint64(measured.Len())
	if listingBytes < 128<<10 {
		t.Fatalf("the listing is %d bytes, want over 128 KiB for this test to mean anything", listingBytes)
	}

	segmentInfo, err := os.Stat(segmentFilePath(dir, 1))
	if err != nil {
		t.Fatalf("stat segment 1: %v", err)
	}
	chainInfo, err := os.Stat(filepath.Join(dir, walIncarnationFile))
	if err != nil {
		t.Fatalf("stat %s: %v", walIncarnationFile, err)
	}
	copySize := uint64(segmentInfo.Size() + chainInfo.Size())
	free := copySize + 1<<20 + listingBytes/2
	previous := walSyscallsAtOpen
	walSyscallsAtOpen = func() walSyscalls {
		sys := previous()
		sys.statfsFree = func(string) (uint64, error) { return free, nil }
		return sys
	}
	t.Cleanup(func() { walSyscallsAtOpen = previous })

	var refused bytes.Buffer
	_, err = RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1]), Output: &refused})
	if err == nil {
		t.Fatalf("RepairWAL went ahead with %d bytes free; the segment copy, the %d-byte listing and the margin need %d",
			free, listingBytes, copySize+listingBytes+1<<20)
	}
	if !strings.Contains(err.Error(), "-repair-log needs") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Errorf("RepairWAL error = %q, want the full-disk refusal", err)
	}
	requireNoRepairAside(t, ringDir)
	if refused.Len() != 0 {
		t.Errorf("the full-disk refusal printed %d bytes of the listing", refused.Len())
	}

	walSyscallsAtOpen = previous
	var streamed largestWriteRecorder
	repaired, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1]), Output: &streamed})
	if err != nil {
		t.Fatalf("RepairWAL with room: %v", err)
	}
	if !bytes.Equal(streamed.Bytes(), measured.Bytes()) {
		t.Errorf("the streamed listing differs from the copy's: %d bytes, want %d", streamed.Len(), measured.Len())
	}
	if streamed.largest > 64<<10 {
		t.Errorf("the listing reached the output in a %d-byte write (%d writes): it was built whole, not streamed", streamed.largest, streamed.writes)
	}
	discardedLines := strings.Count(streamed.String(), "discard sequence ")
	if len(repaired.Frames) >= discardedLines {
		t.Errorf("RepairResult holds %d frames, every one of the %d discarded: the result is not bounded", len(repaired.Frames), discardedLines)
	}
	onDisk, err := os.ReadFile(repaired.DiscardedFile)
	if err != nil {
		t.Fatalf("reading %s: %v", repaired.DiscardedFile, err)
	}
	if !bytes.Equal(onDisk, measured.Bytes()) {
		t.Errorf("discarded.txt is %d bytes, want the %d-byte listing", len(onDisk), measured.Len())
	}
}

// TestWALRepairRerunFindsTheAsideFromAnotherDirectory: the marker an
// interrupted repair leaves names its aside directory by an absolute path, so
// a rerun started from another working directory (the log named by a relative
// path the first time) still finds it. Break by storing the aside path as the
// repair was given it.
func TestWALRepairRerunFindsTheAsideFromAnotherDirectory(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
	damageSecondEntry(t, dir, raw, offsets)

	t.Chdir(filepath.Dir(ringDir))
	relativeDir := filepath.Join(filepath.Base(ringDir), "wal")
	previous := walSyscallsAtOpen
	walSyscallsAtOpen = func() walSyscalls {
		sys := previous()
		sys.ftruncate = func(*os.File, int64) error { return errors.New("injected cut failure") }
		return sys
	}
	t.Cleanup(func() { walSyscallsAtOpen = previous })
	_, err := RepairWAL(relativeDir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])})
	var incomplete *WALRepairIncompleteError
	if !errors.As(err, &incomplete) {
		t.Fatalf("RepairWAL with a failing cut = %v (%T), want *WALRepairIncompleteError", err, err)
	}
	marker, marked, cause := readRepairMarker(dir)
	if !marked || cause != nil {
		t.Fatalf("the interrupted repair left no readable marker (found %v, %v)", marked, cause)
	}
	if !filepath.IsAbs(marker.AsideDir) {
		t.Errorf("the marker names the aside directory %q, not an absolute path", marker.AsideDir)
	}

	walSyscallsAtOpen = previous
	t.Chdir(t.TempDir())
	if _, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])}); err != nil {
		t.Fatalf("the rerun from another directory: %v", err)
	}
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL after the rerun: %v", err)
	}
	closeWAL(t, w)
}
