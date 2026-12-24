package storage

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// newRepairRingDir lays out <ring>/wal as the node does, so the repair's
// aside directory is checked beside wal/ and never inside it.
func newRepairRingDir(t *testing.T) (ringDir, walDir string) {
	t.Helper()
	ringDir = t.TempDir()
	walDir = filepath.Join(ringDir, "wal")
	if err := os.Mkdir(walDir, 0o700); err != nil {
		t.Fatalf("creating the WAL directory: %v", err)
	}
	return ringDir, walDir
}

// requireNoRepairAside fails when a refused repair created a wal-repair-*
// directory beside the WAL.
func requireNoRepairAside(t *testing.T, ringDir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
	if err != nil {
		t.Fatalf("globbing for a repair aside directory: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("a refused repair created aside directories %v", matches)
	}
}

// writeRepairTestLog writes five ring-shaped entries and returns segment 1's
// bytes, the entry offsets, the sequences Append gave back, the position key
// and the non-position key. Entries 1, 3 and 5 use ring classes and position
// keys; entries 2 and 4 use legacy storage ops and non-position keys.
func writeRepairTestLog(t *testing.T, dir string, keys WALKeySource) (raw []byte, offsets []int, seqs []uint64, positionKey, otherKey []byte) {
	t.Helper()
	positionKey = PositionKey(812, 1, LogPosition{Epoch: 4, Seq: 1193})
	otherKey = []byte("repair-secret-key-material!")
	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	entries := []struct {
		bucket string
		op     byte
		key    []byte
		data   string
	}{
		{"", 1, PositionKey(7, 2, LogPosition{Epoch: 1, Seq: 100}), "VALUE-ONE"},
		{"docs", OpInsert, []byte("damaged-key"), "VALUE-TWO"},
		{"", 1, positionKey, "VALUE-THREE"},
		{"docs", OpUpdate, otherKey, "VALUE-FOUR"},
		{"", 4, PositionKey(9, 3, LogPosition{Epoch: 1, Seq: 5}), "VALUE-FIVE"},
	}
	for i, entry := range entries {
		seq, err := w.Append(entry.bucket, entry.op, entry.key, []byte(entry.data))
		if err != nil {
			t.Fatalf("Append %d: %v", i+1, err)
		}
		seqs = append(seqs, seq)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err = os.ReadFile(segmentFilePath(dir, 1))
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, _ = entryOffsetsOf(t, raw)
	if len(offsets) != len(entries) {
		t.Fatalf("entryOffsetsOf found %d entries, want %d", len(offsets), len(entries))
	}
	return raw, offsets, seqs, positionKey, otherKey
}

// damageSecondEntry flips a byte inside entry 2 of segment 1, writes the image
// back and returns it.
func damageSecondEntry(t *testing.T, dir string, raw []byte, offsets []int) []byte {
	t.Helper()
	damaged := append([]byte(nil), raw...)
	damaged[offsets[1]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 1), damaged, 0o600); err != nil {
		t.Fatalf("writing the damaged segment: %v", err)
	}
	return damaged
}

// writeRepairSegmentedLog writes a log of at least wantSegments segments
// through small segments, closes it, and returns each segment's name and
// bytes in index order, the sequences Append gave back, and segment 1's entry
// offsets. Segment 1 has at least three entries, so damage in its second entry
// still leaves a whole frame after it inside segment 1.
func writeRepairSegmentedLog(t *testing.T, dir string, keys WALKeySource, wantSegments int) (names []string, raws [][]byte, seqs []uint64, seg1Offsets []int) {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{SegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	for i := 0; i < 200 && len(w.listSegments()) < wantSegments; i++ {
		seq, err := w.Append("docs", OpInsert, []byte(fmt.Sprintf("key%03d", i)), bytes.Repeat([]byte{'r'}, 150))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append %d: %v", i, err)
		}
		seqs = append(seqs, seq)
	}
	if got := len(w.listSegments()); got < wantSegments {
		_ = w.Close()
		t.Fatalf("the log has %d segments after 200 appends, want at least %d", got, wantSegments)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	refs := (&WAL{dir: dir}).listSegments()
	if len(refs) < wantSegments {
		t.Fatalf("the closed log has %d segments, want at least %d", len(refs), wantSegments)
	}
	for _, ref := range refs {
		raw, err := os.ReadFile(segmentFilePath(dir, ref.index))
		if err != nil {
			t.Fatalf("reading %s: %v", ref.name, err)
		}
		names = append(names, ref.name)
		raws = append(raws, raw)
	}
	seg1Offsets, _ = entryOffsetsOf(t, raws[0])
	if len(seg1Offsets) < 3 {
		t.Fatalf("%s holds %d entries, want at least 3 so damage in its middle keeps a whole frame after it", names[0], len(seg1Offsets))
	}
	return names, raws, seqs, seg1Offsets
}

func repairAsideDirs(t *testing.T, ringDir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
	if err != nil {
		t.Fatalf("globbing for the repair aside directories: %v", err)
	}
	return matches
}

func requireRepairAsideCopy(t *testing.T, asideDir, name string, want []byte, wantMode os.FileMode) {
	t.Helper()
	path := filepath.Join(asideDir, name)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("the aside copy %s is missing: %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != wantMode {
		t.Errorf("the aside copy %s has mode %04o, want %04o", path, perm, wantMode)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the aside copy %s: %v", path, err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the aside copy %s differs from the original (%d bytes, want %d)", path, len(got), len(want))
	}
}

func requireRepairAsideDirMode(t *testing.T, asideDir string) {
	t.Helper()
	info, err := os.Stat(asideDir)
	if err != nil {
		t.Fatalf("stat %s: %v", asideDir, err)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Errorf("the aside directory %s has mode %04o, want 0700", asideDir, perm)
	}
}

// requireLaterOriginalsInAsides checks that every later segment is preserved
// byte for byte in exactly one aside directory, so nothing the repair moved or
// copied was deleted or rewritten.
func requireLaterOriginalsInAsides(t *testing.T, asideDirs, laterNames []string, originals map[string][]byte) {
	t.Helper()
	for _, name := range laterNames {
		found := 0
		for _, aside := range asideDirs {
			got, err := os.ReadFile(filepath.Join(aside, name))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				t.Fatalf("reading the aside copy of %s in %s: %v", name, aside, err)
			}
			found++
			if !bytes.Equal(got, originals[name]) {
				t.Errorf("the aside copy of %s in %s differs from the original", name, aside)
			}
		}
		if found != 1 {
			t.Errorf("the aside directories hold %d copies of %s, want 1", found, name)
		}
	}
}

// TestWALRepairCutsAtTheLastGoodEntryAndNamesEachDiscardedRecordOnce, plain and
// sealed: the repair verifies the offset, cuts at the first damage, lists every
// whole discarded frame once with its decoded position key or its key's
// hex/length, lists the damaged run once, and discarded.txt equals stdout.
// Sealed never prints non-position key bytes. Break: make the listing skip a
// whole frame after the damage (the sequence set check goes red), or print a
// non-position key as hex on a sealed log (the sealed key-bytes check goes
// red).
func TestWALRepairCutsAtTheLastGoodEntryAndNamesEachDiscardedRecordOnce(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			ringDir, dir := newRepairRingDir(t)
			raw, offsets, seqs, _, otherKey := writeRepairTestLog(t, dir, keys)
			damaged := damageSecondEntry(t, dir, raw, offsets)
			path := segmentFilePath(dir, 1)

			var stdout bytes.Buffer
			_, err := RepairWAL(dir, keys, RepairRequest{
				Segment: segmentFileName(1),
				Offset:  int64(offsets[1]),
				Output:  &stdout,
			})
			if err != nil {
				t.Fatalf("RepairWAL: %v", err)
			}

			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading segment 1 after the repair: %v", err)
			}
			if len(after) != offsets[1] {
				t.Fatalf("segment 1 is %d bytes after the repair, want %d (the last good entry's end)", len(after), offsets[1])
			}
			if !bytes.Equal(after, damaged[:offsets[1]]) {
				t.Fatal("the repair changed bytes before the cut point")
			}

			listing := stdout.String()
			if !strings.HasSuffix(listing, "\n") {
				t.Fatalf("listing does not end in a newline: %q", listing)
			}
			lines := strings.Split(strings.TrimSuffix(listing, "\n"), "\n")
			wantLines := []string{
				fmt.Sprintf("discard unreadable bytes: %s offsets %d to %d (%d bytes; the damaged entry)",
					segmentFileName(1), offsets[1], offsets[2]-1, offsets[2]-offsets[1]),
				fmt.Sprintf("discard sequence %d: %s offset %d, %d bytes, op insert, slot 812 database 1 position 4:1193",
					seqs[2], segmentFileName(1), offsets[2], offsets[3]-offsets[2]),
				fmt.Sprintf("discard sequence %d: %s offset %d, %d bytes, op update, %s",
					seqs[3], segmentFileName(1), offsets[3], offsets[4]-offsets[3], repairKeyField(mode.name, otherKey)),
				fmt.Sprintf("discard sequence %d: %s offset %d, %d bytes, op delete, slot 9 database 3 position 1:5",
					seqs[4], segmentFileName(1), offsets[4], len(raw)-offsets[4]),
			}
			if len(lines) != len(wantLines) {
				t.Fatalf("listing has %d lines, want %d:\n%s", len(lines), len(wantLines), listing)
			}
			lineSet := make(map[string]int, len(lines))
			for _, line := range lines {
				lineSet[line]++
			}
			for _, want := range wantLines {
				if lineSet[want] != 1 {
					t.Errorf("listing has %d copies of %q, want 1:\n%s", lineSet[want], want, listing)
				}
			}
			if strings.Contains(listing, "VALUE-") {
				t.Errorf("listing printed entry values:\n%s", listing)
			}

			listed := map[uint64]int{}
			for _, line := range lines {
				rest, ok := strings.CutPrefix(line, "discard sequence ")
				if !ok {
					continue
				}
				seqText, _, ok := strings.Cut(rest, ":")
				if !ok {
					t.Fatalf("sequence line has no colon: %q", line)
				}
				seq, err := strconv.ParseUint(seqText, 10, 64)
				if err != nil {
					t.Fatalf("parsing the sequence of %q: %v", line, err)
				}
				listed[seq]++
			}
			wantDiscarded := seqs[2:]
			if len(listed) != len(wantDiscarded) {
				t.Fatalf("listing named %d sequences %v, want the %d written after the damage %v", len(listed), listed, len(wantDiscarded), wantDiscarded)
			}
			for _, seq := range wantDiscarded {
				if listed[seq] != 1 {
					t.Errorf("sequence %d is listed %d times, want once:\n%s", seq, listed[seq], listing)
				}
			}
			for _, seq := range seqs[:2] {
				if listed[seq] != 0 {
					t.Errorf("sequence %d before the damage is listed as discarded:\n%s", seq, listing)
				}
			}

			if mode.name == "sealed" {
				hexKey := hex.EncodeToString(otherKey)
				if strings.Contains(listing, hexKey) || strings.Contains(listing, string(otherKey)) {
					t.Errorf("the sealed listing printed a non-position key: %q", listing)
				}
			}

			matches, err := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
			if err != nil {
				t.Fatalf("globbing for the aside directory: %v", err)
			}
			if len(matches) != 1 {
				t.Fatalf("repair created %d wal-repair-* directories, want 1: %v", len(matches), matches)
			}
			discardedFile := filepath.Join(matches[0], "discarded.txt")
			written, err := os.ReadFile(discardedFile)
			if err != nil {
				t.Fatalf("reading discarded.txt: %v", err)
			}
			if string(written) != listing {
				t.Fatalf("discarded.txt differs from stdout:\nfile:\n%s\nstdout:\n%s", written, listing)
			}
			inside, err := filepath.Glob(filepath.Join(dir, "wal-repair-*"))
			if err != nil {
				t.Fatalf("globbing inside the WAL directory: %v", err)
			}
			if len(inside) != 0 {
				t.Fatalf("the aside directory was created inside wal/: %v", inside)
			}
		})
	}
}

// repairKeyField is the text expected after "op update, " for a non-position
// key: hex on a plain log, the length only on a sealed one.
func repairKeyField(mode string, key []byte) string {
	if mode == "sealed" {
		return fmt.Sprintf("key %d bytes", len(key))
	}
	return "key " + hex.EncodeToString(key)
}

// TestWALRepairRefusesAnOffsetThatIsNotTheFirstDamage: an argument other than
// the first damage is refused naming the real one and the command to run; a
// clean log is nothing to repair; a format-1 segment is refused by name. None
// changes a file or creates an aside directory.
func TestWALRepairRefusesAnOffsetThatIsNotTheFirstDamage(t *testing.T) {
	t.Run("wrong offset", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damaged := damageSecondEntry(t, dir, raw, offsets)
		wrong := offsets[2]
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(wrong),
		})
		if err == nil {
			t.Fatal("RepairWAL accepted an offset that is not the first damage")
		}
		want := fmt.Sprintf("the first damaged entry is %s:%d, not %s:%d; nothing was changed. Run, with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d",
			segmentFileName(1), offsets[1], segmentFileName(1), wrong, segmentFileName(1), offsets[1])
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("RepairWAL error = %q, want it to contain %q", err, want)
		}
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, damaged) {
			t.Fatal("the refused repair changed segment 1")
		}
	})

	t.Run("wrong segment", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damaged := damageSecondEntry(t, dir, raw, offsets)
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(2),
			Offset:  int64(offsets[1]),
		})
		if err == nil {
			t.Fatal("RepairWAL accepted a segment name that does not hold the first damage")
		}
		want := fmt.Sprintf("the first damaged entry is %s:%d, not %s:%d; nothing was changed. Run, with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d",
			segmentFileName(1), offsets[1], segmentFileName(2), offsets[1], segmentFileName(1), offsets[1])
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("RepairWAL error = %q, want it to contain %q", err, want)
		}
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, damaged) {
			t.Fatal("the refused repair changed segment 1")
		}
	})

	t.Run("nothing to repair", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw := writeLog(t, dir, nil, 3)
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(WALSegmentHeaderLen),
		})
		if err == nil {
			t.Fatal("RepairWAL found damage in a clean log")
		}
		if !errors.Is(err, ErrWALNothingToRepair) {
			t.Errorf("RepairWAL error = %v, want it to match ErrWALNothingToRepair", err)
		}
		want := fmt.Sprintf("the log in %s has no damaged entry; nothing to repair", dir)
		if err.Error() != want {
			t.Fatalf("RepairWAL error = %q, want %q", err, want)
		}
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, raw) {
			t.Fatal("the nothing-to-repair refusal changed segment 1")
		}
	})

	t.Run("format 1 plain", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		segment := rawPlainEntry(1, 2, "docs", "key", []byte("value"), true)
		if err := os.WriteFile(segmentFilePath(dir, 1), segment, 0o600); err != nil {
			t.Fatalf("writing the format-1 segment: %v", err)
		}
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  0,
		})
		if err == nil {
			t.Fatal("RepairWAL accepted a format-1 segment")
		}
		if errors.Is(err, ErrWALNothingToRepair) {
			t.Errorf("RepairWAL treated a format-1 segment as a clean log: %v", err)
		}
		for _, want := range []string{segmentFileName(1), "format 1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
			}
		}
		requireRebuildWithoutAnOlderLog(t, "RepairWAL", err.Error(), dir)
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading the format-1 segment after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, segment) {
			t.Fatal("the refused repair changed the format-1 segment")
		}
	})

	t.Run("format 1 sealed", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		keys := newSealedTestKeySource(t)
		segment := buildV1SealedSegment(t, keys, 1, [][]byte{v1EntryBody(OpInsert, "b", "k", "d")})
		if err := os.WriteFile(segmentFilePath(dir, 1), segment, 0o600); err != nil {
			t.Fatalf("writing the sealed format-1 segment: %v", err)
		}
		_, err := RepairWAL(dir, keys, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  0,
		})
		if err == nil {
			t.Fatal("RepairWAL accepted a sealed format-1 segment")
		}
		if errors.Is(err, ErrWALNothingToRepair) {
			t.Errorf("RepairWAL treated a sealed format-1 segment as a clean log: %v", err)
		}
		for _, want := range []string{segmentFileName(1), "format 1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
			}
		}
		requireRebuildWithoutAnOlderLog(t, "RepairWAL", err.Error(), dir)
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading the sealed format-1 segment after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, segment) {
			t.Fatal("the refused repair changed the sealed format-1 segment")
		}
	})

	t.Run("marker for an earlier position is refused", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damaged := damageSecondEntry(t, dir, raw, offsets)
		markerSegment := segmentFileName(1)
		markerOffset := int64(WALSegmentHeaderLen)
		asideDir := filepath.Join(ringDir, "wal-repair-20260101T000000Z")
		markerBytes := u3WriteMarker(t, dir, markerSegment, markerOffset, asideDir)
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[1]),
		})
		if err == nil {
			t.Fatal("RepairWAL accepted a marker naming a position before the first damage")
		}
		want := fmt.Sprintf("an earlier -repair-log run on this log did not finish at %s:%d, and the log now reads whole up to %s:%d, so a file was changed by hand since. Put the files in %s back into %s, then run: hoarddb-server -repair-log %s:%d",
			markerSegment, markerOffset, segmentFileName(1), offsets[1], asideDir, filepath.Join(ringDir, "wal"), markerSegment, markerOffset)
		if err.Error() != want {
			t.Fatalf("RepairWAL error = %q, want %q", err.Error(), want)
		}
		requireNoRepairAside(t, ringDir)
		gotMarker, readErr := os.ReadFile(filepath.Join(dir, u3RepairMarkerName))
		if readErr != nil {
			t.Fatalf("reading the marker after the refusal: %v", readErr)
		}
		if !bytes.Equal(gotMarker, markerBytes) {
			t.Fatal("the refused repair changed the marker")
		}
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, damaged) {
			t.Fatal("the refused repair changed segment 1")
		}
	})

	t.Run("marker at a later position is accepted and rewritten", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damageSecondEntry(t, dir, raw, offsets)
		markerSegment := segmentFileName(1)
		oldMarkerOffset := int64(offsets[3])
		oldAside := filepath.Join(ringDir, "wal-repair-20260101T000000Z")
		u3WriteMarker(t, dir, markerSegment, oldMarkerOffset, oldAside)

		// The marker is written only after its aside directory exists, so a
		// rewrite must not start from a marker whose aside is gone: the later
		// segments that aside held would drop out of the discarded list.
		beforeMissingAside := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[1]),
		})
		if err == nil {
			t.Fatal("RepairWAL rewrote a marker whose earlier aside directory does not exist")
		}
		for _, want := range []string{"cannot check the earlier repair aside directory", oldAside, "nothing was changed"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to name %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, beforeMissingAside)
		if got := repairAsideDirs(t, ringDir); len(got) != 0 {
			t.Fatalf("the refused repair created aside directories %v, want none", got)
		}

		if err := os.Mkdir(oldAside, 0o700); err != nil {
			t.Fatalf("creating the earlier repair aside directory: %v", err)
		}
		_, err = RepairWAL(dir, nil, RepairRequest{
			Segment: markerSegment,
			Offset:  oldMarkerOffset,
		})
		if err == nil {
			t.Fatal("RepairWAL accepted an argument that is not the first damage")
		}
		wantWrong := fmt.Sprintf("the first damaged entry is %s:%d, not %s:%d; nothing was changed. Run, with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d",
			segmentFileName(1), offsets[1], markerSegment, oldMarkerOffset, segmentFileName(1), offsets[1])
		if !strings.Contains(err.Error(), wantWrong) {
			t.Fatalf("RepairWAL error = %q, want it to contain %q", err, wantWrong)
		}
		gotSeg, gotOff, _ := u3ReadMarker(t, dir)
		if gotSeg != markerSegment || gotOff != oldMarkerOffset {
			t.Fatalf("the wrong-offset refusal changed the marker to %s:%d", gotSeg, gotOff)
		}

		errStop := errors.New("stop after the marker rewrite")
		previousRename := renameFile
		renameFile = func(oldPath, newPath string) error {
			if filepath.Base(newPath) == walIncarnationFile && filepath.Clean(filepath.Dir(newPath)) == filepath.Clean(dir) {
				return errStop
			}
			return previousRename(oldPath, newPath)
		}
		restore := func() { renameFile = previousRename }
		t.Cleanup(restore)
		_, err = RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[1]),
		})
		restore()
		if !errors.Is(err, errStop) {
			t.Fatalf("RepairWAL with a later marker and a fault after the marker = %v, want %v", err, errStop)
		}
		gotSeg, gotOff, gotAside := u3ReadMarker(t, dir)
		if gotSeg != segmentFileName(1) || gotOff != int64(offsets[1]) {
			t.Fatalf("the marker now names %s:%d, want the rewritten %s:%d", gotSeg, gotOff, segmentFileName(1), offsets[1])
		}
		if gotAside != oldAside {
			t.Fatalf("the marker's aside directory is %q, want the earlier aside %q kept across the rewrite", gotAside, oldAside)
		}

		if _, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[1]),
		}); err != nil {
			t.Fatalf("RepairWAL rerun after the marker rewrite: %v", err)
		}
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the rerun: %v", readErr)
		}
		if len(after) != offsets[1] {
			t.Errorf("segment 1 is %d bytes after the rerun, want %d", len(after), offsets[1])
		}
		if _, statErr := os.Stat(filepath.Join(dir, u3RepairMarkerName)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("the rerun left the repair marker: %v", statErr)
		}
	})

	t.Run("unparsable marker refuses", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damaged := damageSecondEntry(t, dir, raw, offsets)
		markerPath := filepath.Join(dir, u3RepairMarkerName)
		garbage := []byte("garbage the parser refuses\n")
		if err := os.WriteFile(markerPath, garbage, 0o600); err != nil {
			t.Fatalf("writing the unparsable marker: %v", err)
		}
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[1]),
		})
		if err == nil {
			t.Fatal("RepairWAL accepted an unparsable repair marker")
		}
		if !strings.Contains(err.Error(), markerPath) {
			t.Errorf("RepairWAL error = %q, want it to name %s", err, markerPath)
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
		after, readErr := os.ReadFile(segmentFilePath(dir, 1))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the refusal: %v", readErr)
		}
		if !bytes.Equal(after, damaged) {
			t.Error("the refused repair changed segment 1")
		}
	})
}

// TestWALRepairRefusesOnAFullDisk: when the statfs seam reports less free
// space than the aside copy's size plus 1 MiB, the repair refuses with the
// text that names both byte counts and the way out, and changes nothing: no
// aside directory, no cut, no output. Break: skip the statfs check (the
// repair cuts and the test sees no error).
func TestWALRepairRefusesOnAFullDisk(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
	damaged := damageSecondEntry(t, dir, raw, offsets)
	segmentPath := segmentFilePath(dir, 1)
	chainPath := filepath.Join(dir, walIncarnationFile)
	chainBefore, err := os.ReadFile(chainPath)
	if err != nil {
		t.Fatalf("reading %s: %v", chainPath, err)
	}
	segmentInfo, err := os.Stat(segmentPath)
	if err != nil {
		t.Fatalf("stat %s: %v", segmentPath, err)
	}
	chainInfo, err := os.Stat(chainPath)
	if err != nil {
		t.Fatalf("stat %s: %v", chainPath, err)
	}
	_, measureDir := copyRepairLog(t, dir)
	var measured bytes.Buffer
	if _, err := RepairWAL(measureDir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1]), Output: &measured}); err != nil {
		t.Fatalf("RepairWAL on a copy, to measure the listing: %v", err)
	}
	needed := uint64(segmentInfo.Size()+chainInfo.Size()) + uint64(measured.Len()) + 1<<20
	free := needed - 1

	previous := walSyscallsAtOpen
	measuredDir := ""
	walSyscallsAtOpen = func() walSyscalls {
		sys := previous()
		sys.statfsFree = func(dirPath string) (uint64, error) {
			measuredDir = dirPath
			return free, nil
		}
		return sys
	}
	t.Cleanup(func() { walSyscallsAtOpen = previous })

	var stdout bytes.Buffer
	_, repairErr := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(1),
		Offset:  int64(offsets[1]),
		Output:  &stdout,
	})
	if repairErr == nil {
		t.Fatal("RepairWAL repaired a log on a filesystem with too little free space")
	}
	want := fmt.Sprintf("-repair-log needs %d bytes free on the filesystem of %s to copy %s aside and write the list of discarded entries before it changes anything, and %d are free. Free space there and run the same command again; nothing was changed",
		needed, ringDir, segmentFileName(1), free)
	if repairErr.Error() != want {
		t.Fatalf("RepairWAL error = %q, want %q", repairErr.Error(), want)
	}
	if measuredDir != ringDir {
		t.Errorf("statfs measured %q, want the ring directory %q", measuredDir, ringDir)
	}
	requireNoRepairAside(t, ringDir)
	if stdout.Len() != 0 {
		t.Errorf("the full-disk refusal printed the discarded listing: %q", stdout.String())
	}
	after, readErr := os.ReadFile(segmentPath)
	if readErr != nil {
		t.Fatalf("reading segment 1 after the refusal: %v", readErr)
	}
	if !bytes.Equal(after, damaged) {
		t.Fatal("the full-disk refusal changed segment 1")
	}
	chainAfter, readErr := os.ReadFile(chainPath)
	if readErr != nil {
		t.Fatalf("reading %s after the refusal: %v", chainPath, readErr)
	}
	if !bytes.Equal(chainAfter, chainBefore) {
		t.Fatal("the full-disk refusal changed incarnation.bson")
	}
}

// requireUnchangedSegment fails when the segment file in dir no longer holds
// the original bytes.
func requireUnchangedSegment(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("reading WAL segment %s: %v", name, err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("WAL segment %s changed (%d bytes, want %d)", name, len(got), len(want))
	}
}

// TestWALRepairPassesOverTheDiscardedSequences: after the repair, opening the
// log and appending gives a sequence above T, the skip's end, so no sequence
// cut from the log is given to a different write. Break: remove the skip
// write from RepairWAL (the append gives sequence 2).
func TestWALRepairPassesOverTheDiscardedSequences(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			_, dir := newRepairRingDir(t)
			raw, offsets, seqs, _, _ := writeRepairTestLog(t, dir, keys)
			damageSecondEntry(t, dir, raw, offsets)

			if _, err := RepairWAL(dir, keys, RepairRequest{
				Segment: segmentFileName(1),
				Offset:  int64(offsets[1]),
			}); err != nil {
				t.Fatalf("RepairWAL: %v", err)
			}

			lastGood := seqs[0]
			wantThrough := seqs[len(seqs)-1]
			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL after the repair: %v", err)
			}
			defer closeWAL(t, w)
			if skips := w.Skips(); len(skips) != 1 || skips[0] != (WALSkip{After: lastGood, Through: wantThrough}) {
				t.Fatalf("the repaired log records skips %v, want [{%d %d}]", skips, lastGood, wantThrough)
			}
			seq, err := w.Append("docs", OpInsert, []byte("after-repair"), []byte("value"))
			if err != nil {
				t.Fatalf("Append after the repair: %v", err)
			}
			if seq <= wantThrough {
				t.Fatalf("the first append after the repair is sequence %d, want above T=%d", seq, wantThrough)
			}
		})
	}
}

// TestWALRepairAfterAnEarlierSkip: a log that passed over a run and then took
// damage in the first frame of the next segment must merge the repair's new
// skip with the earlier one, validate the merged list before writing the
// chain, and leave a chain that reads back and a node that opens. Break:
// append the new skip unmerged (the chain becomes unreadable).
func TestWALRepairAfterAnEarlierSkip(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			_, dir := newRepairRingDir(t)

			const written = 3
			const fastForwardTo = written + 1
			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			if last := appendN(t, w, written); last != written {
				t.Fatalf("the setup log ends at sequence %d, want %d", last, written)
			}
			if moved, err := w.FastForward(fastForwardTo); err != nil || !moved {
				t.Fatalf("FastForward(%d) moved=%v err=%v, want a move", fastForwardTo, moved, err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close after the fast-forward: %v", err)
			}

			w, err = OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("reopening after the fast-forward: %v", err)
			}
			seq, err := w.Append("docs", OpInsert, []byte("after-skip"), bytes.Repeat([]byte{'r'}, 200))
			if err != nil {
				t.Fatalf("Append after the fast-forward: %v", err)
			}
			if seq != fastForwardTo+1 {
				t.Fatalf("the append after the fast-forward is sequence %d, want %d", seq, fastForwardTo+1)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close after the append: %v", err)
			}

			segment := segmentFileName(2)
			raw, err := os.ReadFile(segmentFilePath(dir, 2))
			if err != nil {
				t.Fatalf("reading %s: %v", segment, err)
			}
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 1 || offsets[0] != int(WALSegmentHeaderLen) {
				t.Fatalf("%s holds entries at %v, want one at %d", segment, offsets, WALSegmentHeaderLen)
			}
			damaged := append([]byte(nil), raw...)
			damaged[offsets[0]+20] ^= 0xff
			if err := os.WriteFile(segmentFilePath(dir, 2), damaged, 0o600); err != nil {
				t.Fatalf("writing the damaged %s: %v", segment, err)
			}

			minFrame := walSegmentFormat{sealed: mode.name == "sealed"}.probeMinFrame()
			unreadable := nonZeroExtent(damaged[offsets[0]:])
			wantThrough := max(uint64(written), uint64(fastForwardTo)) + (uint64(unreadable)+uint64(minFrame)-1)/uint64(minFrame)
			wantByMode := map[string]uint64{"plain": 16, "sealed": 10}
			if wantThrough != wantByMode[mode.name] {
				t.Fatalf("the %s setup gives T=%d, want %d", mode.name, wantThrough, wantByMode[mode.name])
			}
			if wantThrough <= fastForwardTo {
				t.Fatalf("the setup gives T=%d, want it above the earlier skip's end %d", wantThrough, fastForwardTo)
			}
			wantSkip := WALSkip{After: written, Through: wantThrough}

			if _, err := RepairWAL(dir, keys, RepairRequest{
				Segment: segment,
				Offset:  int64(offsets[0]),
			}); err != nil {
				t.Fatalf("RepairWAL: %v", err)
			}

			record, found, err := loadIncarnationChain(dir)
			if err != nil {
				t.Fatalf("the repaired chain file does not read back: %v", err)
			}
			if !found {
				t.Fatal("the repaired chain file is missing")
			}
			if skips := record.skips; len(skips) != 1 || skips[0] != wantSkip {
				t.Fatalf("the repaired chain records skips %v, want the single merged skip %v", record.skips, wantSkip)
			}

			w, err = OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("opening the repaired log: %v", err)
			}
			defer closeWAL(t, w)
			if got := w.LastSequence(); got != wantThrough {
				t.Fatalf("the reopened log's LastSequence is %d, want T=%d", got, wantThrough)
			}
		})
	}
}
