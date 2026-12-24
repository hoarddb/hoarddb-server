package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestWALOpenRefusesADamagedMiddleEntryOfTheActiveSegment: a flipped byte in an
// entry that has whole entries after it is damage, not a torn tail. The open
// refuses with WALDamagedError naming the last good entry and what it would
// discard, and changes no byte on disk. Break by making the probe return "no
// whole frame", which cuts the segment to its first entry as before.
func TestWALOpenRefusesADamagedMiddleEntryOfTheActiveSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeLog(t, dir, keys, 5)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 5 {
				t.Fatalf("entryOffsetsOf found %d entries, want 5", len(offsets))
			}
			damaged := append([]byte(nil), raw...)
			damaged[offsets[1]+20] ^= 0xff // inside entry 2, so its checksum fails
			path := segmentFilePath(dir, 1)
			if err := os.WriteFile(path, damaged, 0o600); err != nil {
				t.Fatalf("writing the damaged segment: %v", err)
			}

			w, err := OpenWAL(dir, keys)
			if err == nil {
				_ = w.Close()
				t.Fatalf("OpenWAL accepted a damaged middle entry at offset %d, want a refusal", offsets[1])
			}
			var damagedErr *WALDamagedError
			if !errors.As(err, &damagedErr) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damagedErr.Segment != segmentFileName(1) || damagedErr.Path != path {
				t.Errorf("Segment/Path = %q/%q, want %q/%q", damagedErr.Segment, damagedErr.Path, segmentFileName(1), path)
			}
			if damagedErr.Offset != int64(offsets[1]) {
				t.Errorf("Offset = %d, want %d", damagedErr.Offset, offsets[1])
			}
			if damagedErr.LastGoodSeq != 1 || damagedErr.LastGoodOffset != int64(offsets[0]) {
				t.Errorf("last good = sequence %d at offset %d, want sequence 1 at offset %d",
					damagedErr.LastGoodSeq, damagedErr.LastGoodOffset, offsets[0])
			}
			if damagedErr.Whole != 3 || damagedErr.FirstWholeSeq != 3 || damagedErr.LastWholeSeq != 5 {
				t.Errorf("whole frames = %d (sequences %d to %d), want 3 (3 to 5)",
					damagedErr.Whole, damagedErr.FirstWholeSeq, damagedErr.LastWholeSeq)
			}
			if damagedErr.Undecided {
				t.Error("Undecided is set on a decided refusal")
			}
			if want := int64(len(damaged) - offsets[1]); damagedErr.DiscardBytes != want {
				t.Errorf("DiscardBytes = %d, want %d", damagedErr.DiscardBytes, want)
			}
			for _, want := range []string{
				fmt.Sprintf("the entry at offset %d failed its checksum", offsets[1]),
				"The last good entry is sequence 1 at offset",
				fmt.Sprintf("discard everything from offset %d on (%d bytes)", offsets[1], len(damaged)-offsets[1]),
				"nothing was changed",
			} {
				if !strings.Contains(damagedErr.Error(), want) {
					t.Errorf("error %q lacks %q", damagedErr.Error(), want)
				}
			}

			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the segment after the refused open: %v", err)
			}
			if !bytes.Equal(after, damaged) {
				t.Fatalf("the refused open changed %s: %d bytes before, %d after", segmentFileName(1), len(damaged), len(after))
			}
			if segments := (&WAL{dir: dir}).listSegments(); len(segments) != 1 {
				t.Fatalf("the refused open left %d segments, want only %s", len(segments), segmentFileName(1))
			}
		})
	}
}

// TestWALOpenStillCutsATornTail: a partial last frame, a damaged last frame
// with nothing after it, and a zero tail still open, are cut where the
// entries end, and report a recovery when non-zero bytes were dropped. Break
// by refusing on any non-zero extent after the scan stops.
func TestWALOpenStillCutsATornTail(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			type tornCase struct {
				name        string
				image       func(t *testing.T, raw []byte, offsets []int) []byte
				wantEnd     func(rawLen int, offsets []int) int
				wantDrop    func(image []byte, offsets []int) int64
				wantLastSeq uint64
				wantRecov   bool
				wantReason  string
			}
			cases := []tornCase{
				{
					name: "partial last frame",
					image: func(_ *testing.T, raw []byte, offsets []int) []byte {
						return append([]byte(nil), raw[:offsets[3]+16]...)
					},
					wantEnd:     func(int, []int) int { return 0 }, // set to offsets[3] below
					wantDrop:    func(image []byte, offsets []int) int64 { return nonZeroExtent(image[offsets[3]:]) },
					wantLastSeq: 3,
					wantRecov:   true,
					wantReason:  "offset",
				},
				{
					name: "damaged last frame with nothing after it",
					image: func(_ *testing.T, raw []byte, offsets []int) []byte {
						image := append([]byte(nil), raw...)
						image[offsets[3]+20] ^= 0xff
						return image
					},
					wantEnd:     func(int, []int) int { return 0 },
					wantDrop:    func(image []byte, offsets []int) int64 { return nonZeroExtent(image[offsets[3]:]) },
					wantLastSeq: 3,
					wantRecov:   true,
					wantReason:  "failed its checksum",
				},
				{
					name: "zero tail",
					image: func(_ *testing.T, raw []byte, _ []int) []byte {
						return append(append([]byte(nil), raw...), make([]byte, 256)...)
					},
					wantEnd:     func(rawLen int, _ []int) int { return rawLen },
					wantDrop:    func([]byte, []int) int64 { return 0 },
					wantLastSeq: 4,
					wantRecov:   false,
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					dir := t.TempDir()
					raw := writeLog(t, dir, keys, 4)
					offsets, _ := entryOffsetsOf(t, raw)
					if len(offsets) != 4 {
						t.Fatalf("entryOffsetsOf found %d entries, want 4", len(offsets))
					}
					image := tc.image(t, raw, offsets)
					wantEnd := tc.wantEnd(len(raw), offsets)
					if tc.wantRecov && wantEnd == 0 {
						wantEnd = offsets[3]
					}
					path := segmentFilePath(dir, 1)
					if err := os.WriteFile(path, image, 0o600); err != nil {
						t.Fatalf("writing the torn segment: %v", err)
					}

					w, err := OpenWAL(dir, keys)
					if err != nil {
						t.Fatalf("OpenWAL on a torn tail = %v, want it cut and opened", err)
					}
					defer closeWAL(t, w)
					if got := w.LastSequence(); got != tc.wantLastSeq {
						t.Fatalf("LastSequence() = %d, want %d", got, tc.wantLastSeq)
					}
					recovery := w.Recovery()
					if !tc.wantRecov {
						if recovery != nil {
							t.Fatalf("Recovery() = %+v on a zero tail, want nil", *recovery)
						}
					} else {
						if recovery == nil {
							t.Fatal("Recovery() = nil after cutting a torn tail, want the report")
						}
						if recovery.Segment != 1 || recovery.RecoveredTo != int64(wantEnd) {
							t.Errorf("Recovery = %+v, want segment 1 recovered to %d", *recovery, wantEnd)
						}
						if want := tc.wantDrop(image, offsets); recovery.DroppedBytes != want {
							t.Errorf("Recovery.DroppedBytes = %d, want %d", recovery.DroppedBytes, want)
						}
						if !strings.Contains(recovery.Reason, tc.wantReason) {
							t.Errorf("Recovery.Reason = %q, want it to contain %q", recovery.Reason, tc.wantReason)
						}
					}
					after, err := os.ReadFile(path)
					if err != nil {
						t.Fatalf("reading the cut segment: %v", err)
					}
					if len(after) != wantEnd {
						t.Fatalf("segment size after the cut = %d, want %d", len(after), wantEnd)
					}
					if !bytes.Equal(after, image[:wantEnd]) {
						t.Fatalf("the cut changed bytes before offset %d", wantEnd)
					}
				})
			}
		})
	}
}

// TestWALOpenRefusesAZeroWordWithWholeEntriesAfterIt: a zeroed frame after
// good entries, with whole frames after it, is damage and refuses the open
// rather than ending the log at the zero word. Break by ending the probe at
// the zero word instead of scanning past it.
func TestWALOpenRefusesAZeroWordWithWholeEntriesAfterIt(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeLog(t, dir, keys, 4)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 4 {
				t.Fatalf("entryOffsetsOf found %d entries, want 4", len(offsets))
			}
			image := append([]byte(nil), raw...)
			for i := offsets[1]; i < offsets[2]; i++ {
				image[i] = 0
			}
			path := segmentFilePath(dir, 1)
			if err := os.WriteFile(path, image, 0o600); err != nil {
				t.Fatalf("writing the zeroed segment: %v", err)
			}

			w, err := OpenWAL(dir, keys)
			if err == nil {
				_ = w.Close()
				t.Fatalf("OpenWAL accepted a zeroed frame at offset %d with whole frames after it", offsets[1])
			}
			var damagedErr *WALDamagedError
			if !errors.As(err, &damagedErr) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damagedErr.Offset != int64(offsets[1]) {
				t.Errorf("Offset = %d, want %d", damagedErr.Offset, offsets[1])
			}
			if damagedErr.LastGoodSeq != 1 || damagedErr.LastGoodOffset != int64(offsets[0]) {
				t.Errorf("last good = sequence %d at offset %d, want sequence 1 at offset %d",
					damagedErr.LastGoodSeq, damagedErr.LastGoodOffset, offsets[0])
			}
			if damagedErr.Whole != 2 || damagedErr.FirstWholeSeq != 3 || damagedErr.LastWholeSeq != 4 {
				t.Errorf("whole frames = %d (sequences %d to %d), want 2 (3 to 4)",
					damagedErr.Whole, damagedErr.FirstWholeSeq, damagedErr.LastWholeSeq)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the segment after the refused open: %v", err)
			}
			if !bytes.Equal(after, image) {
				t.Fatal("the refused open changed the zeroed segment")
			}
		})
	}
}

// TestWALProbeIgnoresFramesThatDoNotRise: a checksum-valid copy of an earlier
// frame of the same generation placed after the damage does not rise, so it
// is not a whole frame and the segment is cut as a torn tail. Break by
// dropping the rising-sequence filter, which turns the copy into a whole
// frame and refuses the open.
func TestWALProbeIgnoresFramesThatDoNotRise(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeLog(t, dir, keys, 3)
			offsets, end := entryOffsetsOf(t, raw)
			if len(offsets) != 3 {
				t.Fatalf("entryOffsetsOf found %d entries, want 3", len(offsets))
			}
			image := append([]byte(nil), raw...)
			image[offsets[2]+20] ^= 0xff
			copied := append([]byte(nil), raw[offsets[0]:offsets[1]]...)
			image = append(image, copied...)
			if end != len(raw) {
				t.Fatalf("entryOffsetsOf end = %d, want %d", end, len(raw))
			}
			path := segmentFilePath(dir, 1)
			if err := os.WriteFile(path, image, 0o600); err != nil {
				t.Fatalf("writing the segment with a non-rising copy: %v", err)
			}

			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL on a non-rising frame after damage = %v, want the torn tail cut", err)
			}
			defer closeWAL(t, w)
			if got := w.LastSequence(); got != 2 {
				t.Fatalf("LastSequence() = %d, want 2", got)
			}
			recovery := w.Recovery()
			if recovery == nil || recovery.RecoveredTo != int64(offsets[2]) {
				t.Fatalf("Recovery() = %+v, want the segment cut at offset %d", recovery, offsets[2])
			}
			if want := int64(len(image) - offsets[2]); recovery.DroppedBytes != want {
				t.Errorf("Recovery.DroppedBytes = %d, want %d", recovery.DroppedBytes, want)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the cut segment: %v", err)
			}
			if len(after) != offsets[2] || !bytes.Equal(after, image[:offsets[2]]) {
				t.Fatalf("the segment after the cut = %d bytes, want %d unchanged bytes", len(after), offsets[2])
			}
			seq, err := w.Append("bucket", OpInsert, []byte("next"), []byte("payload"))
			if err != nil {
				t.Fatalf("Append after cutting the torn tail: %v", err)
			}
			if seq != 3 {
				t.Fatalf("the next append got sequence %d, want 3", seq)
			}
		})
	}
}

// snapshotWALSegments copies every segment in dir by index so a refused open
// can be required to leave each one byte for byte as it was.
func snapshotWALSegments(t *testing.T, dir string) map[int][]byte {
	t.Helper()
	snapshot := make(map[int][]byte)
	for _, seg := range (&WAL{dir: dir}).listSegments() {
		raw, err := os.ReadFile(segmentFilePath(dir, seg.index))
		if err != nil {
			t.Fatalf("reading %s for the snapshot: %v", seg.name, err)
		}
		snapshot[seg.index] = raw
	}
	return snapshot
}

// requireSegmentsUnchanged requires dir to hold exactly the segments in before,
// byte for byte, so a refused open created none and cut none.
func requireSegmentsUnchanged(t *testing.T, dir string, before map[int][]byte) {
	t.Helper()
	after := snapshotWALSegments(t, dir)
	if len(after) != len(before) {
		t.Fatalf("the refused open left %d segments, want %d", len(after), len(before))
	}
	for index, want := range before {
		got, ok := after[index]
		if !ok {
			t.Fatalf("the refused open removed %s", segmentFileName(index))
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("the refused open changed %s: %d bytes before, %d after", segmentFileName(index), len(want), len(got))
		}
	}
}

// scanSegmentForTest scans one segment of dir the way the open sees it, with
// no earlier segment to carry a sequence from.
func scanSegmentForTest(t *testing.T, dir string, keys WALKeySource, index int) walScanResult {
	t.Helper()
	w := &WAL{dir: dir, keys: keys}
	scanned, err := scanWholeSegment(w, segmentRef{name: segmentFileName(index), index: index})
	if err != nil {
		t.Fatalf("scanning %s: %v", segmentFileName(index), err)
	}
	return scanned
}

// damageFirstFrame applies mutate to the first frame of segment index, starting
// at its entry start, and writes the image back.
func damageFirstFrame(t *testing.T, dir string, index int, mutate func(raw []byte, start int)) {
	t.Helper()
	path := segmentFilePath(dir, index)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s before damaging its first frame: %v", segmentFileName(index), err)
	}
	if !hasSegmentHeader(raw) {
		t.Fatalf("%s has no format-2 header", segmentFileName(index))
	}
	mutate(raw, WALSegmentHeaderLen)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged first frame of %s: %v", segmentFileName(index), err)
	}
}

func flipSequenceInFirstFrame(raw []byte, start int) {
	raw[start+8+3] ^= 0xff
}

func flipStoredChecksumInFirstFrame(raw []byte, start int) {
	raw[start+3] ^= 0xff
}

func flipLengthWordInFirstFrame(raw []byte, start int) {
	raw[start+4] ^= 0xff
}

// emptyHighestSegment cuts the highest segment of dir to its header, as a
// crash after an open named it leaves it, so the walk-down reaches a lower one.
func emptyHighestSegment(t *testing.T, dir string) {
	t.Helper()
	listed := (&WAL{dir: dir}).listSegments()
	if len(listed) == 0 {
		t.Fatal("the log holds no segment to empty")
	}
	highest := listed[len(listed)-1]
	path := segmentFilePath(dir, highest.index)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s to empty it: %v", highest.name, err)
	}
	if len(raw) <= WALSegmentHeaderLen {
		t.Fatalf("%s is already header only", highest.name)
	}
	if err := os.WriteFile(path, raw[:WALSegmentHeaderLen], 0o600); err != nil {
		t.Fatalf("cutting %s to its header: %v", highest.name, err)
	}
}

// requireFirstFrameRefusal opens dir and requires a WALDamagedError for the
// first frame of segment wantIndex, with wantLastGoodSeq as its last good
// sequence, every segment unchanged and no new segment.
func requireFirstFrameRefusal(t *testing.T, dir string, keys WALKeySource, wantIndex int, wantLastGoodSeq uint64) *WALDamagedError {
	t.Helper()
	before := snapshotWALSegments(t, dir)
	w, err := OpenWAL(dir, keys)
	if err == nil {
		_ = w.Close()
		t.Fatalf("OpenWAL accepted a damaged first frame in %s, want a refusal", segmentFileName(wantIndex))
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	path := segmentFilePath(dir, wantIndex)
	if damaged.Segment != segmentFileName(wantIndex) || damaged.Path != path {
		t.Errorf("Segment/Path = %q/%q, want %q/%q", damaged.Segment, damaged.Path, segmentFileName(wantIndex), path)
	}
	if damaged.Offset != int64(WALSegmentHeaderLen) {
		t.Errorf("Offset = %d, want %d, the segment's entry start", damaged.Offset, WALSegmentHeaderLen)
	}
	if damaged.LastGoodOffset != -1 {
		t.Errorf("LastGoodOffset = %d, want -1 for damage at the first frame", damaged.LastGoodOffset)
	}
	if damaged.LastGoodSeq != wantLastGoodSeq {
		t.Errorf("LastGoodSeq = %d, want %d", damaged.LastGoodSeq, wantLastGoodSeq)
	}
	var wantDiscard int64
	for index, raw := range before {
		if index < wantIndex {
			continue
		}
		wantDiscard += int64(len(raw))
		if index == wantIndex {
			wantDiscard -= int64(WALSegmentHeaderLen)
		}
	}
	if damaged.DiscardBytes != wantDiscard {
		t.Errorf("DiscardBytes = %d, want %d", damaged.DiscardBytes, wantDiscard)
	}
	if damaged.Undecided {
		t.Error("Undecided is set on a decided refusal")
	}
	var later int
	for index := range before {
		if index > wantIndex {
			later++
		}
	}
	if damaged.BelowNewest != (later > 0) || damaged.LaterSegments != later || damaged.ChainFloor != 0 {
		t.Errorf("belowNewest=%v later=%d floor=%d, want %v, %d, 0",
			damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor, later > 0, later)
	}
	if !strings.Contains(damaged.Error(), "the first entry of this segment failed its check") {
		t.Errorf("error %q lacks the first-frame variant", damaged.Error())
	}
	requireSegmentsUnchanged(t, dir, before)
	return damaged
}

// writeLogWithFilledHighestSegment writes a three-segment log whose highest
// segment holds more than one entry, so damaging its first frame leaves whole
// frames after the damage in that segment.
func writeLogWithFilledHighestSegment(t *testing.T, dir string, keys WALKeySource) {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{SegmentBytes: 600})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	entryLen := probeEntrySize(keys != nil, "bucket", "key000", 40)
	for i := 0; ; i++ {
		if len(w.listSegments()) > 3 {
			_ = w.Close()
			t.Fatalf("the log rotated past segment 3 while filling its highest segment")
		}
		if len(w.listSegments()) == 3 && w.activeIndex == 3 && w.writeOff+entryLen > w.maxFileSize {
			break
		}
		appendKeyed(t, w, i, 1)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing the three-segment log: %v", err)
	}
	if listed := (&WAL{dir: dir}).listSegments(); len(listed) != 3 {
		t.Fatalf("the log holds %d segments, want 3", len(listed))
	}
}

// TestWALOpenRefusesADamagedFirstEntryOfALowerSegment: the open checks a lower
// segment's first frame before using its sequence, and refuses a damaged one
// naming that segment and its entry start, whether the frame's sequence
// changed or only its checksum or length did. The same refusal names the
// highest segment when its own first frame is damaged and whole frames follow
// it. Every segment stays byte for byte unchanged and no new segment is
// created. Break by using the unverified first sequence.
func TestWALOpenRefusesADamagedFirstEntryOfALowerSegment(t *testing.T) {
	layouts := []struct {
		name      string
		build     func(t *testing.T, dir string, keys WALKeySource)
		wantIndex int
	}{
		{
			name: "lower segment with one above",
			build: func(t *testing.T, dir string, keys WALKeySource) {
				writeSegmentedLog(t, dir, keys, 2)
			},
			wantIndex: 2,
		},
		{
			name: "lower segment with two above",
			build: func(t *testing.T, dir string, keys WALKeySource) {
				writeSegmentedLog(t, dir, keys, 3)
				emptyHighestSegment(t, dir)
			},
			wantIndex: 2,
		},
		{
			name: "lowest segment with two above",
			build: func(t *testing.T, dir string, keys WALKeySource) {
				writeSegmentedLog(t, dir, keys, 2)
				emptyHighestSegment(t, dir)
			},
			wantIndex: 1,
		},
	}
	mutations := []struct {
		name   string
		mutate func(raw []byte, start int)
	}{
		{"flipped sequence byte", flipSequenceInFirstFrame},
		{"flipped stored checksum byte", flipStoredChecksumInFirstFrame},
		{"flipped length word", flipLengthWordInFirstFrame},
	}
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			for _, layout := range layouts {
				for _, mutation := range mutations {
					t.Run(layout.name+"/"+mutation.name, func(t *testing.T) {
						dir := t.TempDir()
						layout.build(t, dir, keys)
						var wantLastGood uint64
						if layout.wantIndex > 1 {
							below := scanSegmentForTest(t, dir, keys, layout.wantIndex-1)
							if below.entryCount == 0 {
								t.Fatalf("segment %d below the damage holds no entry", layout.wantIndex-1)
							}
							wantLastGood = below.lastSeq
						}
						damageFirstFrame(t, dir, layout.wantIndex, mutation.mutate)
						_ = requireFirstFrameRefusal(t, dir, keys, layout.wantIndex, wantLastGood)
					})
				}
			}

			t.Run("highest segment with whole frames after", func(t *testing.T) {
				dir := t.TempDir()
				writeLogWithFilledHighestSegment(t, dir, keys)
				below := scanSegmentForTest(t, dir, keys, 2)
				highest := scanSegmentForTest(t, dir, keys, 3)
				if highest.entryCount < 2 {
					t.Fatalf("the highest segment holds %d entries, want at least 2 after the damaged first frame", highest.entryCount)
				}
				wantWhole := highest.entryCount - 1
				wantFirstWhole := highest.entries[1].Seq
				wantLastWhole := highest.entries[highest.entryCount-1].Seq
				damageFirstFrame(t, dir, 3, flipStoredChecksumInFirstFrame)
				damaged := requireFirstFrameRefusal(t, dir, keys, 3, below.lastSeq)
				if damaged.Whole != wantWhole || damaged.FirstWholeSeq != wantFirstWhole || damaged.LastWholeSeq != wantLastWhole {
					t.Errorf("whole frames = %d (sequences %d to %d), want %d (sequences %d to %d)",
						damaged.Whole, damaged.FirstWholeSeq, damaged.LastWholeSeq,
						wantWhole, wantFirstWhole, wantLastWhole)
				}
			})
		})
	}
}

// TestWALDamagedRefusalClaimsOnlyWhatTheOpenFound: the refusal never says that
// later segments hold entries when the damaged segment is the newest, and never
// counts "0 whole entries" when nothing was looked for or found after the damage.
func TestWALDamagedRefusalClaimsOnlyWhatTheOpenFound(t *testing.T) {
	t.Run("first entry of the newest segment", func(t *testing.T) {
		dir := t.TempDir()
		writeLogWithFilledHighestSegment(t, dir, nil)
		highest := scanSegmentForTest(t, dir, nil, 3)
		damageFirstFrame(t, dir, 3, flipStoredChecksumInFirstFrame)
		refusal := requireOpenDamaged(t, dir)
		if strings.Contains(refusal, "later segment") {
			t.Errorf("error %q speaks of later segments, and the damaged segment is the newest", refusal)
		}
		want := fmt.Sprintf("the first entry of this segment failed its check, and %d whole entries follow it (sequences %d to %d). ",
			highest.entryCount-1, highest.entries[1].Seq, highest.entries[highest.entryCount-1].Seq)
		if highest.entryCount == 2 {
			want = fmt.Sprintf("the first entry of this segment failed its check, and 1 whole entry follows it (sequence %d). ", highest.entries[1].Seq)
		}
		if !strings.Contains(refusal, want) {
			t.Errorf("error %q lacks %q", refusal, want)
		}
	})

	t.Run("last entry of a lower segment under an empty newest one", func(t *testing.T) {
		dir := t.TempDir()
		writeSegmentedLog(t, dir, nil, 2)
		emptyHighestSegment(t, dir)
		listed := (&WAL{dir: dir}).listSegments()
		lower := listed[len(listed)-2].index
		start := int(scanSegmentForTest(t, dir, nil, lower).lastOffset)
		path := segmentFilePath(dir, lower)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s before damaging its last entry: %v", segmentFileName(lower), err)
		}
		flipStoredChecksumInFirstFrame(raw, start)
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("writing the damaged last entry of %s: %v", segmentFileName(lower), err)
		}
		refusal := requireOpenDamaged(t, dir)
		if strings.Contains(refusal, "0 whole entries") {
			t.Errorf("error %q counts no entries as following the damage", refusal)
		}
		if want := ", and 1 later segment file lies above this one. "; !strings.Contains(refusal, want) {
			t.Errorf("error %q lacks %q", refusal, want)
		}
	})
}

// requireOpenDamaged opens dir, requires a WALDamagedError with every segment
// unchanged, and returns its text.
func requireOpenDamaged(t *testing.T, dir string) string {
	t.Helper()
	before := snapshotWALSegments(t, dir)
	w, err := OpenWAL(dir, nil)
	if err == nil {
		_ = w.Close()
		t.Fatal("OpenWAL accepted a damaged log, want a refusal")
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	requireSegmentsUnchanged(t, dir, before)
	return damaged.Error()
}
