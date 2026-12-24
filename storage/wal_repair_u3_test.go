package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// u3RepairMarkerName is the transient file a repair writes while it changes
// the log.
const u3RepairMarkerName = "repair-in-progress"

// u3WriteMarker writes a repair marker directly in the format the repair
// writes it: one line with the segment, the offset and the aside directory.
func u3WriteMarker(t *testing.T, dir, segment string, offset int64, asideDir string) []byte {
	t.Helper()
	contents := []byte(fmt.Sprintf("%s %d %s\n", segment, offset, asideDir))
	if err := os.WriteFile(filepath.Join(dir, u3RepairMarkerName), contents, 0o600); err != nil {
		t.Fatalf("writing the repair marker: %v", err)
	}
	return contents
}

// u3ReadMarker parses the repair marker the repair wrote.
func u3ReadMarker(t *testing.T, dir string) (segment string, offset int64, asideDir string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, u3RepairMarkerName))
	if err != nil {
		t.Fatalf("reading the repair marker: %v", err)
	}
	line := strings.TrimSuffix(string(raw), "\n")
	parts := strings.SplitN(line, " ", 3)
	if len(parts) != 3 {
		t.Fatalf("repair marker %q is not three fields", string(raw))
	}
	if _, err := fmt.Sscanf(parts[1], "%d", &offset); err != nil {
		t.Fatalf("parsing the repair marker offset %q: %v", parts[1], err)
	}
	return parts[0], offset, parts[2]
}

// u3ErrorFields finds one error in err's unwrap chain by its concrete type
// name and returns its struct value. Reaching the marker and incomplete-repair
// errors this way keeps this test file compiling on a commit that predates
// those types, so the tests fail there by assertion instead of a build error.
func u3ErrorFields(err error, typeName string) (reflect.Value, bool) {
	for err != nil {
		v := reflect.ValueOf(err)
		if v.Kind() == reflect.Pointer && !v.IsNil() {
			elem := v.Elem()
			if elem.Kind() == reflect.Struct && elem.Type().Name() == typeName {
				return elem, true
			}
		}
		err = errors.Unwrap(err)
	}
	return reflect.Value{}, false
}

func u3StringField(fields reflect.Value, name string) string {
	return fields.FieldByName(name).String()
}

func u3Int64Field(fields reflect.Value, name string) int64 {
	return fields.FieldByName(name).Int()
}

func u3ErrorField(fields reflect.Value, name string) error {
	field := fields.FieldByName(name)
	if !field.IsValid() || field.Kind() != reflect.Interface || field.IsNil() {
		return nil
	}
	cause, _ := field.Interface().(error)
	return cause
}

// u3RunZeroed reports a run's Zeroed and DamagedEntry flags; the Zeroed field
// may be absent on a tree that predates the zeroed-run listing.
func u3RunZeroed(run RepairRun) (zeroed, damaged bool) {
	fields := reflect.ValueOf(run)
	damaged = fields.FieldByName("DamagedEntry").Bool()
	field := fields.FieldByName("Zeroed")
	if field.IsValid() && field.Kind() == reflect.Bool {
		zeroed = field.Bool()
	}
	return zeroed, damaged
}

// u3FrameSeqs returns the sequences of the whole frames a repair listed.
func u3FrameSeqs(res RepairResult) map[uint64]int {
	seqs := make(map[uint64]int, len(res.Frames))
	for _, frame := range res.Frames {
		seqs[frame.Seq]++
	}
	return seqs
}

// u3RequireFrameSeqs checks that exactly want were listed, once each.
func u3RequireFrameSeqs(t *testing.T, res RepairResult, want []uint64) {
	t.Helper()
	got := u3FrameSeqs(res)
	if len(got) != len(want) {
		t.Fatalf("repair listed %d whole frames, want %d %v (got %v)", len(got), len(want), want, got)
	}
	for _, seq := range want {
		if got[seq] != 1 {
			t.Errorf("sequence %d is listed %d times, want once", seq, got[seq])
		}
	}
}

// TestWALRepairTreatsALowerSegmentsDamagedLastEntryAsDamage: a lower segment
// whose last entry is damaged makes the open and the repair agree it is
// damage at that entry, not a clean log. Break: remove the lower-segment term
// from the shared verdict (the repair answers "nothing to repair" while the
// open refuses).
func TestWALRepairTreatsALowerSegmentsDamagedLastEntryAsDamage(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	raw := writeLog(t, dir, nil, 5)
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL to add the empty newest segment: %v", err)
	}
	closeWAL(t, w)
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) != 5 {
		t.Fatalf("entryOffsetsOf found %d entries, want 5", len(offsets))
	}
	damaged := append([]byte(nil), raw...)
	damaged[offsets[4]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 1), damaged, 0o600); err != nil {
		t.Fatalf("writing the damaged segment 1: %v", err)
	}

	opened, openErr := OpenWAL(dir, nil)
	if openErr == nil {
		closeWAL(t, opened)
		t.Fatal("OpenWAL accepted a lower segment whose last entry is damaged")
	}
	var damagedErr *WALDamagedError
	if !errors.As(openErr, &damagedErr) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", openErr, openErr)
	}
	if damagedErr.Segment != segmentFileName(1) || damagedErr.Offset != int64(offsets[4]) {
		t.Fatalf("OpenWAL refusal = %s:%d, want %s:%d", damagedErr.Segment, damagedErr.Offset, segmentFileName(1), offsets[4])
	}

	res, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(1),
		Offset:  int64(offsets[4]),
	})
	if err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	if res.Segment != segmentFileName(1) || res.Offset != int64(offsets[4]) {
		t.Errorf("RepairResult = %s:%d, want %s:%d", res.Segment, res.Offset, segmentFileName(1), offsets[4])
	}
	after, readErr := os.ReadFile(segmentFilePath(dir, 1))
	if readErr != nil {
		t.Fatalf("reading segment 1 after the repair: %v", readErr)
	}
	if len(after) != offsets[4] {
		t.Errorf("segment 1 is %d bytes after the repair, want %d", len(after), offsets[4])
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}
	reopened, openErr := OpenWAL(dir, nil)
	if openErr != nil {
		t.Fatalf("OpenWAL after the repair: %v", openErr)
	}
	closeWAL(t, reopened)

	t.Run("zeroed last entry", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw := writeLog(t, dir, nil, 5)
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL to add the empty newest segment: %v", err)
		}
		closeWAL(t, w)
		offsets, end := entryOffsetsOf(t, raw)
		if len(offsets) != 5 {
			t.Fatalf("entryOffsetsOf found %d entries, want 5", len(offsets))
		}
		zeroed := append([]byte(nil), raw...)
		for i := offsets[4]; i < end; i++ {
			zeroed[i] = 0
		}
		if err := os.WriteFile(segmentFilePath(dir, 1), zeroed, 0o600); err != nil {
			t.Fatalf("writing the zeroed segment 1: %v", err)
		}

		opened, openErr := OpenWAL(dir, nil)
		if openErr == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWAL accepted a lower segment whose last entry reads back as zeros")
		}
		var damagedErr *WALDamagedError
		if !errors.As(openErr, &damagedErr) {
			t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", openErr, openErr)
		}
		if damagedErr.Segment != segmentFileName(1) || damagedErr.Offset != int64(offsets[4]) {
			t.Fatalf("OpenWAL refusal = %s:%d, want %s:%d", damagedErr.Segment, damagedErr.Offset, segmentFileName(1), offsets[4])
		}

		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(offsets[4]),
		})
		if err != nil {
			t.Fatalf("RepairWAL of a zeroed lower last entry: %v", err)
		}
		if res.Segment != segmentFileName(1) || res.Offset != int64(offsets[4]) {
			t.Errorf("RepairResult = %s:%d, want %s:%d", res.Segment, res.Offset, segmentFileName(1), offsets[4])
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
		}
	})
}

// TestWALRepairOfAPostSkipSegmentListsAndPassesOverItsEntries: a damaged
// first frame of the segment written after a FastForward skip still lists its
// four whole frames and passes over every discarded sequence. Break: compute
// the skip end without the chain floor.
func TestWALRepairOfAPostSkipSegmentListsAndPassesOverItsEntries(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	writeLog(t, dir, nil, 5)
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	if moved, err := w.FastForward(1_000_005); err != nil || !moved {
		closeWAL(t, w)
		t.Fatalf("FastForward(1000005) moved=%v err=%v, want a move", moved, err)
	}
	seqs := u2Append(t, w, 5)
	closeWAL(t, w)
	if seqs[0] != 1_000_006 || seqs[4] != 1_000_010 {
		t.Fatalf("appends after the skip gave sequences %v, want 1000006..1000010", seqs)
	}
	raw, err := os.ReadFile(segmentFilePath(dir, 2))
	if err != nil {
		t.Fatalf("reading segment 2: %v", err)
	}
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) != 5 {
		t.Fatalf("segment 2 holds %d entries, want 5", len(offsets))
	}
	raw[offsets[0]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 2), raw, 0o600); err != nil {
		t.Fatalf("writing the damaged segment 2: %v", err)
	}

	var out bytes.Buffer
	res, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(2),
		Offset:  int64(offsets[0]),
		Output:  &out,
	})
	if err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	u3RequireFrameSeqs(t, res, seqs[1:])
	if res.SkipThrough != seqs[4] {
		t.Errorf("SkipThrough = %d, want %d", res.SkipThrough, seqs[4])
	}
	for _, seq := range seqs[1:] {
		want := fmt.Sprintf("discard sequence %d: ", seq)
		if !strings.Contains(out.String(), want) {
			t.Errorf("listing lacks %q:\n%s", want, out.String())
		}
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}
	reopened, openErr := OpenWAL(dir, nil)
	if openErr != nil {
		t.Fatalf("OpenWAL after the repair: %v", openErr)
	}
	next, appendErr := reopened.Append("bucket", OpInsert, []byte("after-repair"), []byte("value"))
	closeWAL(t, reopened)
	if appendErr != nil {
		t.Fatalf("Append after the repair: %v", appendErr)
	}
	if next <= seqs[4] {
		t.Errorf("the next append got sequence %d, want above the discarded %d", next, seqs[4])
	}

	t.Run("skip floor anchors a lower post-skip segment", func(t *testing.T) {
		_, dir := newRepairRingDir(t)
		writeLog(t, dir, nil, 5)
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL: %v", err)
		}
		if moved, err := w.FastForward(1_000_005); err != nil || !moved {
			closeWAL(t, w)
			t.Fatalf("FastForward(1000005) moved=%v err=%v, want a move", moved, err)
		}
		seqs := u2Append(t, w, 1)
		closeWAL(t, w)
		if len(seqs) != 1 || seqs[0] != 1_000_006 {
			t.Fatalf("append after the skip gave %v, want [1000006]", seqs)
		}
		empty, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL for an empty segment above the post-skip segment: %v", err)
		}
		closeWAL(t, empty)
		raw, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		offsets, _ := entryOffsetsOf(t, raw)
		if len(offsets) != 1 {
			t.Fatalf("segment 2 holds %d entries, want 1", len(offsets))
		}
		damaged := append([]byte(nil), raw...)
		damaged[offsets[0]+20] ^= 0xff
		if err := os.WriteFile(segmentFilePath(dir, 2), damaged, 0o600); err != nil {
			t.Fatalf("writing the damaged segment 2: %v", err)
		}

		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(2),
			Offset:  int64(offsets[0]),
		})
		if err != nil {
			t.Fatalf("RepairWAL: %v", err)
		}
		if res.Segment != segmentFileName(2) || res.Offset != int64(offsets[0]) {
			t.Errorf("RepairResult = %s:%d, want %s:%d", res.Segment, res.Offset, segmentFileName(2), offsets[0])
		}
		if res.SkipThrough <= 1_000_005 {
			t.Errorf("SkipThrough = %d, want above the recorded skip end 1000005", res.SkipThrough)
		}
	})
}

// TestWALRepairListsALowerPostSkipSegmentsEntries: a lower segment written
// after a skip whose first frame is damaged lists its four whole frames and
// the two in the segment above, six in all. Break: compute the skip end
// without the chain floor or drop the later segment's whole frames.
func TestWALRepairListsALowerPostSkipSegmentsEntries(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	writeLog(t, dir, nil, 5)
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	if moved, err := w.FastForward(1_000_005); err != nil || !moved {
		closeWAL(t, w)
		t.Fatalf("FastForward(1000005) moved=%v err=%v, want a move", moved, err)
	}
	seg2Seqs := u2Append(t, w, 5)
	closeWAL(t, w)
	w, err = OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("reopening for segment 3: %v", err)
	}
	seg3Seqs := u2Append(t, w, 2)
	closeWAL(t, w)
	if len(seg2Seqs) != 5 || len(seg3Seqs) != 2 {
		t.Fatalf("fixture appended %d and %d entries, want 5 and 2", len(seg2Seqs), len(seg3Seqs))
	}
	raw, err := os.ReadFile(segmentFilePath(dir, 2))
	if err != nil {
		t.Fatalf("reading segment 2: %v", err)
	}
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) != 5 {
		t.Fatalf("segment 2 holds %d entries, want 5", len(offsets))
	}
	raw[offsets[0]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 2), raw, 0o600); err != nil {
		t.Fatalf("writing the damaged segment 2: %v", err)
	}

	var out bytes.Buffer
	res, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(2),
		Offset:  int64(offsets[0]),
		Output:  &out,
	})
	if err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	want := append(append([]uint64(nil), seg2Seqs[1:]...), seg3Seqs...)
	u3RequireFrameSeqs(t, res, want)
	for _, seq := range want {
		if !strings.Contains(out.String(), fmt.Sprintf("discard sequence %d: ", seq)) {
			t.Errorf("listing lacks sequence %d:\n%s", seq, out.String())
		}
	}
	if res.SkipThrough != seg3Seqs[len(seg3Seqs)-1] {
		t.Errorf("SkipThrough = %d, want %d", res.SkipThrough, seg3Seqs[len(seg3Seqs)-1])
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}

	t.Run("lower post-skip segment with a zeroed tail lists the zeroed run", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		writeLog(t, dir, nil, 5)
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL: %v", err)
		}
		if moved, err := w.FastForward(1_000_005); err != nil || !moved {
			closeWAL(t, w)
			t.Fatalf("FastForward(1000005) moved=%v err=%v, want a move", moved, err)
		}
		u2Append(t, w, 5)
		closeWAL(t, w)
		w, err = OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("reopening for segment 3: %v", err)
		}
		u2Append(t, w, 2)
		closeWAL(t, w)

		raw2, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		offsets2, _ := entryOffsetsOf(t, raw2)
		if len(offsets2) != 5 {
			t.Fatalf("segment 2 holds %d entries, want 5", len(offsets2))
		}
		raw2[offsets2[0]+20] ^= 0xff
		for i := offsets2[4]; i < len(raw2); i++ {
			raw2[i] = 0
		}
		if err := os.WriteFile(segmentFilePath(dir, 2), raw2, 0o600); err != nil {
			t.Fatalf("writing the damaged segment 2: %v", err)
		}

		var out bytes.Buffer
		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(2),
			Offset:  int64(offsets2[0]),
			Output:  &out,
		})
		if err != nil {
			t.Fatalf("RepairWAL: %v", err)
		}
		wantZero := fmt.Sprintf("discard zeroed bytes: %s offsets %d to %d", segmentFileName(2), offsets2[4], len(raw2)-1)
		if !strings.Contains(out.String(), wantZero) {
			t.Errorf("listing lacks %q:\n%s", wantZero, out.String())
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
		}
		if res.Segment != segmentFileName(2) || res.Offset != int64(offsets2[0]) {
			t.Errorf("RepairResult = %s:%d, want %s:%d", res.Segment, res.Offset, segmentFileName(2), offsets2[0])
		}
	})
}

// TestWALRepairAfterARefusalWithTwoDamagedSegments: after a refusal naming the
// lowest damaged segment, the repair lists the whole frames in the segment
// above and the next append never reuses a discarded sequence. Its rotation
// variant does the same with two segments written by one lifetime.
func TestWALRepairAfterARefusalWithTwoDamagedSegments(t *testing.T) {
	t.Run("two lifetimes", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		writeLog(t, dir, nil, 400)
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL for segment 2: %v", err)
		}
		seg2Seqs := u2Append(t, w, 5)
		closeWAL(t, w)
		if seg2Seqs[0] != 401 || seg2Seqs[4] != 405 {
			t.Fatalf("segment 2 holds sequences %v, want 401..405", seg2Seqs)
		}
		p1, p2 := segmentFilePath(dir, 1), segmentFilePath(dir, 2)
		raw1, err := os.ReadFile(p1)
		if err != nil {
			t.Fatalf("reading segment 1: %v", err)
		}
		raw2, err := os.ReadFile(p2)
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		o1, _ := entryOffsetsOf(t, raw1)
		o2, _ := entryOffsetsOf(t, raw2)
		if len(o1) < 3 || len(o2) != 5 {
			t.Fatalf("segment offsets are %v and %v, want at least 3 and 5", o1, o2)
		}
		raw1[o1[1]+20] ^= 0xff
		raw2[o2[0]+20] ^= 0xff
		if err := os.WriteFile(p1, raw1, 0o600); err != nil {
			t.Fatalf("writing damaged segment 1: %v", err)
		}
		if err := os.WriteFile(p2, raw2, 0o600); err != nil {
			t.Fatalf("writing damaged segment 2: %v", err)
		}
		opened, openErr := OpenWAL(dir, nil)
		if openErr == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWAL accepted two damaged segments")
		}
		var damagedErr *WALDamagedError
		if !errors.As(openErr, &damagedErr) {
			t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", openErr, openErr)
		}
		if damagedErr.Segment != segmentFileName(1) || damagedErr.Offset != int64(o1[1]) {
			t.Fatalf("OpenWAL refusal = %s:%d, want %s:%d", damagedErr.Segment, damagedErr.Offset, segmentFileName(1), o1[1])
		}

		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: damagedErr.Segment,
			Offset:  damagedErr.Offset,
		})
		if err != nil {
			t.Fatalf("RepairWAL: %v", err)
		}
		if len(res.Frames) != 402 {
			t.Fatalf("repair listed %d whole frames, want 402 (3 to 400 and 402 to 405)", len(res.Frames))
		}
		got := u3FrameSeqs(res)
		for seq := uint64(3); seq <= 400; seq++ {
			if got[seq] != 1 {
				t.Errorf("sequence %d is listed %d times, want once", seq, got[seq])
			}
		}
		for _, seq := range seg2Seqs[1:] {
			if got[seq] != 1 {
				t.Errorf("sequence %d is listed %d times, want once", seq, got[seq])
			}
		}
		for _, seq := range []uint64{2, 401} {
			if got[seq] != 0 {
				t.Errorf("damaged sequence %d is listed as a whole frame", seq)
			}
		}
		if res.SkipThrough != seg2Seqs[4] {
			t.Errorf("SkipThrough = %d, want %d", res.SkipThrough, seg2Seqs[4])
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
		}
		reopened, openErr := OpenWAL(dir, nil)
		if openErr != nil {
			t.Fatalf("OpenWAL after the repair: %v", openErr)
		}
		next, appendErr := reopened.Append("bucket", OpInsert, []byte("after-repair"), []byte("value"))
		closeWAL(t, reopened)
		if appendErr != nil {
			t.Fatalf("Append after the repair: %v", appendErr)
		}
		if next != 406 {
			t.Errorf("the next append got sequence %d, want 406", next)
		}
	})

	t.Run("one lifetime rotation", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		opts := WALOptions{SegmentBytes: 4096}
		w, err := OpenWALWithOptions(dir, nil, opts)
		if err != nil {
			t.Fatalf("OpenWALWithOptions: %v", err)
		}
		seqs := u2Append(t, w, 57)
		closeWAL(t, w)
		listed := (&WAL{dir: dir}).listSegments()
		if len(listed) != 2 {
			t.Fatalf("the rotated log holds %d segments, want 2", len(listed))
		}
		p1, p2 := segmentFilePath(dir, 1), segmentFilePath(dir, 2)
		raw1, err := os.ReadFile(p1)
		if err != nil {
			t.Fatalf("reading segment 1: %v", err)
		}
		raw2, err := os.ReadFile(p2)
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		o1, _ := entryOffsetsOf(t, raw1)
		o2, _ := entryOffsetsOf(t, raw2)
		if len(o1) != 52 || len(o2) != 5 {
			t.Fatalf("the segments hold %d and %d entries, want 52 and 5", len(o1), len(o2))
		}
		raw1[o1[1]+20] ^= 0xff
		raw2[o2[0]+20] ^= 0xff
		if err := os.WriteFile(p1, raw1, 0o600); err != nil {
			t.Fatalf("writing damaged segment 1: %v", err)
		}
		if err := os.WriteFile(p2, raw2, 0o600); err != nil {
			t.Fatalf("writing damaged segment 2: %v", err)
		}
		opened, openErr := OpenWALWithOptions(dir, nil, opts)
		if openErr == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWALWithOptions accepted two damaged segments")
		}
		var damagedErr *WALDamagedError
		if !errors.As(openErr, &damagedErr) {
			t.Fatalf("OpenWALWithOptions error = %v (%T), want *WALDamagedError", openErr, openErr)
		}
		if damagedErr.Segment != segmentFileName(1) || damagedErr.Offset != int64(o1[1]) {
			t.Fatalf("OpenWALWithOptions refusal = %s:%d, want %s:%d", damagedErr.Segment, damagedErr.Offset, segmentFileName(1), o1[1])
		}

		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: damagedErr.Segment,
			Offset:  damagedErr.Offset,
		})
		if err != nil {
			t.Fatalf("RepairWAL: %v", err)
		}
		// Segment 1 held 1..52 and segment 2 held 53..57: after the damage at
		// entry 2 of segment 1 and entry 1 of segment 2, the whole frames are
		// 3..52 and 54..57, 54 frames in all.
		var want []uint64
		want = append(want, seqs[2:52]...)
		want = append(want, seqs[53:57]...)
		u3RequireFrameSeqs(t, res, want)
		if res.SkipThrough != 57 {
			t.Errorf("SkipThrough = %d, want 57", res.SkipThrough)
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
		}
		reopened, openErr := OpenWALWithOptions(dir, nil, opts)
		if openErr != nil {
			t.Fatalf("OpenWALWithOptions after the repair: %v", openErr)
		}
		next, appendErr := reopened.Append("bucket", OpInsert, []byte("after-repair"), []byte("value"))
		closeWAL(t, reopened)
		if appendErr != nil {
			t.Fatalf("Append after the repair: %v", appendErr)
		}
		if next != 58 {
			t.Errorf("the next append got sequence %d, want 58", next)
		}
	})

	t.Run("zeroed run in the lower damaged segment", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		opts := WALOptions{SegmentBytes: 4096}
		w, err := OpenWALWithOptions(dir, nil, opts)
		if err != nil {
			t.Fatalf("OpenWALWithOptions: %v", err)
		}
		u2Append(t, w, 57)
		closeWAL(t, w)

		raw1, err := os.ReadFile(segmentFilePath(dir, 1))
		if err != nil {
			t.Fatalf("reading segment 1: %v", err)
		}
		o1, end1 := entryOffsetsOf(t, raw1)
		if len(o1) != 52 {
			t.Fatalf("segment 1 holds %d entries, want 52", len(o1))
		}
		for i := o1[22]; i < end1; i++ {
			raw1[i] = 0
		}
		if err := os.WriteFile(segmentFilePath(dir, 1), raw1, 0o600); err != nil {
			t.Fatalf("writing the zeroed segment 1: %v", err)
		}
		raw2, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		o2, _ := entryOffsetsOf(t, raw2)
		if len(o2) != 5 {
			t.Fatalf("segment 2 holds %d entries, want 5", len(o2))
		}
		raw2[o2[0]+20] ^= 0xff
		if err := os.WriteFile(segmentFilePath(dir, 2), raw2, 0o600); err != nil {
			t.Fatalf("writing the damaged segment 2: %v", err)
		}

		opened, openErr := OpenWALWithOptions(dir, nil, opts)
		if openErr == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWALWithOptions accepted a lower segment with a zeroed tail and a damaged segment above")
		}
		var damagedErr *WALDamagedError
		if !errors.As(openErr, &damagedErr) {
			t.Fatalf("OpenWALWithOptions error = %v (%T), want *WALDamagedError", openErr, openErr)
		}
		if damagedErr.Segment != segmentFileName(1) || damagedErr.Offset != int64(o1[22]) {
			t.Fatalf("OpenWALWithOptions refusal = %s:%d, want %s:%d", damagedErr.Segment, damagedErr.Offset, segmentFileName(1), o1[22])
		}

		var out bytes.Buffer
		res, err := RepairWAL(dir, nil, RepairRequest{
			Segment: segmentFileName(1),
			Offset:  int64(o1[22]),
			Output:  &out,
		})
		if err != nil {
			t.Fatalf("RepairWAL: %v", err)
		}
		if res.Segment != segmentFileName(1) || res.Offset != int64(o1[22]) {
			t.Errorf("RepairResult = %s:%d, want %s:%d", res.Segment, res.Offset, segmentFileName(1), o1[22])
		}
		wantZero := fmt.Sprintf("discard zeroed bytes: %s offsets %d to %d", segmentFileName(1), o1[22], end1-1)
		if !strings.Contains(out.String(), wantZero) {
			t.Errorf("listing lacks %q:\n%s", wantZero, out.String())
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
		}
	})
}

// TestWALRepairSyncsTheAsideCopyBeforeItChangesTheLog: the aside copy's fsync
// and its directory's fsync are recorded at the walSyscalls seam before the
// marker, the chain write and the cut. Break: drop the aside copy's fsync
// (the test sees no copy fsync).
func TestWALRepairSyncsTheAsideCopyBeforeItChangesTheLog(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
	damageSecondEntry(t, dir, raw, offsets)

	var timeline []string
	previousSys := walSyscallsAtOpen
	walSyscallsAtOpen = func() walSyscalls {
		sys := previousSys()
		realFsync := sys.fsync
		sys.fsync = func(file *os.File) error {
			if err := realFsync(file); err != nil {
				return err
			}
			if strings.Contains(file.Name(), "wal-repair-") && filepath.Base(file.Name()) != "discarded.txt" {
				timeline = append(timeline, "aside-copy-fsync "+filepath.Base(file.Name()))
			}
			return nil
		}
		realSyncDir := sys.syncDir
		sys.syncDir = func(dirPath string) error {
			if err := realSyncDir(dirPath); err != nil {
				return err
			}
			if strings.Contains(dirPath, "wal-repair-") {
				timeline = append(timeline, "aside-dir-sync")
			}
			return nil
		}
		realTruncate := sys.ftruncate
		sys.ftruncate = func(file *os.File, size int64) error {
			if err := realTruncate(file, size); err != nil {
				return err
			}
			timeline = append(timeline, "cut")
			return nil
		}
		return sys
	}
	t.Cleanup(func() { walSyscallsAtOpen = previousSys })

	previousRename := renameFile
	renameFile = func(oldPath, newPath string) error {
		if err := previousRename(oldPath, newPath); err != nil {
			return err
		}
		switch filepath.Base(newPath) {
		case u3RepairMarkerName:
			timeline = append(timeline, "marker-write")
		case walIncarnationFile:
			timeline = append(timeline, "chain-write")
		}
		return nil
	}
	t.Cleanup(func() { renameFile = previousRename })

	if _, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(1),
		Offset:  int64(offsets[1]),
	}); err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}

	index := func(name string) int {
		for i, event := range timeline {
			if event == name {
				return i
			}
		}
		return -1
	}
	firstCopy, firstDirSync := -1, -1
	for i, event := range timeline {
		if strings.HasPrefix(event, "aside-copy-fsync ") && firstCopy < 0 {
			firstCopy = i
		}
		if event == "aside-dir-sync" && firstDirSync < 0 {
			firstDirSync = i
		}
	}
	marker, chain, cut := index("marker-write"), index("chain-write"), index("cut")
	if firstCopy < 0 {
		t.Fatalf("no aside copy fsync was recorded at the walSyscalls seam: %v", timeline)
	}
	if firstDirSync < 0 {
		t.Fatalf("no aside directory fsync was recorded at the walSyscalls seam: %v", timeline)
	}
	if marker < 0 || chain < 0 || cut < 0 {
		t.Fatalf("timeline lacks marker-write, chain-write or cut: %v", timeline)
	}
	if firstCopy >= marker || firstCopy >= chain || firstCopy >= cut {
		t.Errorf("the aside copy fsync at %d is not before the marker %d, chain write %d and cut %d: %v", firstCopy, marker, chain, cut, timeline)
	}
	if firstDirSync >= marker || firstDirSync >= chain || firstDirSync >= cut {
		t.Errorf("the aside directory fsync at %d is not before the marker %d, chain write %d and cut %d: %v", firstDirSync, marker, chain, cut, timeline)
	}
	if marker >= chain || chain >= cut {
		t.Errorf("order is marker %d, chain write %d, cut %d; want marker, then chain write, then cut: %v", marker, chain, cut, timeline)
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}
}

// u3ZeroedTailLog builds one lifetime's log with 57 entries in two 4 KiB
// segments and zeroes the last three frames of segment 1 (offsets 3805 to
// 4035), leaving segment 2 holding sequences 53 to 57.
func u3ZeroedTailLog(t *testing.T) (ringDir, dir string, offsets []int, raw []byte) {
	t.Helper()
	ringDir, dir = newRepairRingDir(t)
	opts := WALOptions{SegmentBytes: 4096}
	w, err := OpenWALWithOptions(dir, nil, opts)
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	u2Append(t, w, 57)
	closeWAL(t, w)
	raw, err = os.ReadFile(segmentFilePath(dir, 1))
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, _ = entryOffsetsOf(t, raw)
	if len(offsets) != 52 {
		t.Fatalf("segment 1 holds %d entries, want 52", len(offsets))
	}
	if offsets[49] != 3805 {
		t.Fatalf("the last three frames of segment 1 start at %d, want 3805", offsets[49])
	}
	for i := offsets[49]; i < len(raw); i++ {
		raw[i] = 0
	}
	if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
		t.Fatalf("writing zeroed segment 1: %v", err)
	}
	return ringDir, dir, offsets, raw
}

// TestWALRepairOfAZeroedTailBelowTheNewestSegment: the argument the reader
// printed for a zeroed tail of a lower segment is accepted, the repair writes
// one zeroed-bytes line for offsets 3805 to 4035 and one line each for
// sequences 53 to 57, and skips through 57. Break: treat zeros below the
// newest segment as a zero tail (the verify walk answers "nothing to
// repair").
func TestWALRepairOfAZeroedTailBelowTheNewestSegment(t *testing.T) {
	ringDir, dir, offsets, _ := u3ZeroedTailLog(t)
	wantArg := fmt.Sprintf("%s:%d", segmentFileName(1), offsets[49])

	// The reader refuses with that argument; open succeeds first because the
	// newest segment still holds entries.
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	_, readErr := w.ReadFrom(1)
	closeWAL(t, w)
	if readErr == nil {
		t.Fatal("ReadFrom over a zeroed tail of a lower segment returned no error")
	}
	if !strings.Contains(readErr.Error(), "-repair-log "+wantArg) {
		t.Fatalf("ReadFrom error = %q, want it to name -repair-log %s", readErr, wantArg)
	}

	var out bytes.Buffer
	res, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(1),
		Offset:  int64(offsets[49]),
		Output:  &out,
	})
	if err != nil {
		t.Fatalf("RepairWAL with the reader's argument %s: %v", wantArg, err)
	}
	u3RequireFrameSeqs(t, res, []uint64{53, 54, 55, 56, 57})
	wantZeroLine := fmt.Sprintf("discard zeroed bytes: %s offsets 3805 to 4035 (231 bytes; they read back as zeros where entries had been written)", segmentFileName(1))
	if !strings.Contains(out.String(), wantZeroLine) {
		t.Errorf("listing lacks %q:\n%s", wantZeroLine, out.String())
	}
	for _, seq := range []uint64{53, 54, 55, 56, 57} {
		if !strings.Contains(out.String(), fmt.Sprintf("discard sequence %d: ", seq)) {
			t.Errorf("listing lacks sequence %d:\n%s", seq, out.String())
		}
	}
	foundZero := false
	for _, run := range res.Runs {
		if run.Segment == segmentFileName(1) && run.Start == 3805 && run.End == 4035 {
			foundZero = true
			if zeroed, damaged := u3RunZeroed(run); !zeroed || damaged {
				t.Errorf("zeroed run = %+v, want Zeroed true and DamagedEntry false", run)
			}
		}
	}
	if !foundZero {
		t.Errorf("RepairResult.Runs = %+v, want the zeroed run %s offsets 3805 to 4035", res.Runs, segmentFileName(1))
	}
	if res.SkipThrough != 57 {
		t.Errorf("SkipThrough = %d, want 57", res.SkipThrough)
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}
	reopened, openErr := OpenWAL(dir, nil)
	if openErr != nil {
		t.Fatalf("OpenWAL after the repair: %v", openErr)
	}
	next, appendErr := reopened.Append("bucket", OpInsert, []byte("after-repair"), []byte("value"))
	closeWAL(t, reopened)
	if appendErr != nil {
		t.Fatalf("Append after the repair: %v", appendErr)
	}
	if next <= 57 {
		t.Errorf("the next append got sequence %d, want above 57", next)
	}
}

// TestWALRepairSkipEndCountsAZeroedRun: entry 2 of segment 1 is damaged,
// entries 23 to 52 read back as zeros and every entry of segment 2 is
// damaged. The listing has the zeroed run at offsets 1726 to 4035, the skip
// ends at 151, and the next append is above 57. Break: compute U without the
// zeroed bytes.
func TestWALRepairSkipEndCountsAZeroedRun(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	opts := WALOptions{SegmentBytes: 4096}
	w, err := OpenWALWithOptions(dir, nil, opts)
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	u2Append(t, w, 57)
	closeWAL(t, w)

	p1 := segmentFilePath(dir, 1)
	raw, err := os.ReadFile(p1)
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, end := entryOffsetsOf(t, raw)
	if len(offsets) != 52 {
		t.Fatalf("segment 1 holds %d entries, want 52", len(offsets))
	}
	if offsets[22] != 1726 || end != 4036 {
		t.Fatalf("segment 1's zeroed run runs from %d to %d, want 1726 to 4035", offsets[22], end-1)
	}
	raw[offsets[1]+20] ^= 0xff
	for i := offsets[22]; i < end; i++ {
		raw[i] = 0
	}
	if err := os.WriteFile(p1, raw, 0o600); err != nil {
		t.Fatalf("writing damaged segment 1: %v", err)
	}
	p2 := segmentFilePath(dir, 2)
	raw2, err := os.ReadFile(p2)
	if err != nil {
		t.Fatalf("reading segment 2: %v", err)
	}
	offsets2, _ := entryOffsetsOf(t, raw2)
	if len(offsets2) != 5 {
		t.Fatalf("segment 2 holds %d entries, want 5", len(offsets2))
	}
	for _, off := range offsets2 {
		raw2[off+20] ^= 0xff
	}
	if err := os.WriteFile(p2, raw2, 0o600); err != nil {
		t.Fatalf("writing damaged segment 2: %v", err)
	}

	var out bytes.Buffer
	res, err := RepairWAL(dir, nil, RepairRequest{
		Segment: segmentFileName(1),
		Offset:  int64(offsets[1]),
		Output:  &out,
	})
	if err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	wantZeroLine := fmt.Sprintf("discard zeroed bytes: %s offsets 1726 to 4035 (2310 bytes; they read back as zeros where entries had been written)", segmentFileName(1))
	if !strings.Contains(out.String(), wantZeroLine) {
		t.Errorf("listing lacks %q:\n%s", wantZeroLine, out.String())
	}
	foundZero := false
	for _, run := range res.Runs {
		if run.Segment == segmentFileName(1) && run.Start == 1726 && run.End == 4035 {
			foundZero = true
			if zeroed, damaged := u3RunZeroed(run); !zeroed || damaged {
				t.Errorf("zeroed run = %+v, want Zeroed true and DamagedEntry false", run)
			}
		}
	}
	if !foundZero {
		t.Errorf("RepairResult.Runs = %+v, want the zeroed run %s offsets 1726 to 4035", res.Runs, segmentFileName(1))
	}
	if res.SkipThrough != 151 {
		t.Errorf("SkipThrough = %d, want 151", res.SkipThrough)
	}
	if got := repairAsideDirs(t, ringDir); len(got) != 1 {
		t.Errorf("the repair created %d aside directories, want 1: %v", len(got), got)
	}
	reopened, openErr := OpenWALWithOptions(dir, nil, opts)
	if openErr != nil {
		t.Fatalf("OpenWALWithOptions after the repair: %v", openErr)
	}
	next, appendErr := reopened.Append("bucket", OpInsert, []byte("after-repair"), []byte("value"))
	closeWAL(t, reopened)
	if appendErr != nil {
		t.Fatalf("Append after the repair: %v", appendErr)
	}
	if next <= 57 {
		t.Errorf("the next append got sequence %d, want above 57", next)
	}
}

// TestWALOpenRefusesAnUnfinishedRepair: a marker alone refuses the open with
// WALRepairUnfinishedError and changes nothing; a marker that cannot be
// parsed refuses too, with Cause set.
func TestWALOpenRefusesAnUnfinishedRepair(t *testing.T) {
	t.Run("parseable marker", func(t *testing.T) {
		dir := t.TempDir()
		writeLog(t, dir, nil, 3)
		asideDir := filepath.Join(filepath.Dir(dir), "wal-repair-20261219T101500Z")
		u3WriteMarker(t, dir, segmentFileName(1), 24, asideDir)
		before := u2SnapshotAll(t, dir)

		opened, err := OpenWAL(dir, nil)
		if err == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWAL accepted a log with an unfinished-repair marker")
		}
		if !strings.Contains(err.Error(), "did not finish") {
			t.Errorf("OpenWAL error = %v, want it to say the repair did not finish", err)
		}
		fields, ok := u3ErrorFields(err, "WALRepairUnfinishedError")
		if !ok {
			t.Fatalf("OpenWAL error = %v (%T), want *WALRepairUnfinishedError", err, err)
		}
		segment := u3StringField(fields, "Segment")
		offset := u3Int64Field(fields, "Offset")
		gotAside := u3StringField(fields, "AsideDir")
		if segment != segmentFileName(1) || offset != 24 || gotAside != asideDir {
			t.Errorf("WALRepairUnfinishedError = %s:%d aside %s, want %s:24 aside %s", segment, offset, gotAside, segmentFileName(1), asideDir)
		}
		marker := u3StringField(fields, "MarkerPath")
		cause := u3ErrorField(fields, "Cause")
		if marker != filepath.Join(dir, u3RepairMarkerName) || cause != nil {
			t.Errorf("WALRepairUnfinishedError MarkerPath/Cause = %q/%v, want %q/nil", marker, cause, filepath.Join(dir, u3RepairMarkerName))
		}
		command := fmt.Sprintf("hoarddb-server -repair-log %s:24", segmentFileName(1))
		for _, want := range []string{segmentFileName(1) + ":24", asideDir, command} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("OpenWAL error = %v, want it to name %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
	})

	t.Run("unparsable marker", func(t *testing.T) {
		dir := t.TempDir()
		writeLog(t, dir, nil, 3)
		markerPath := filepath.Join(dir, u3RepairMarkerName)
		ringDir := filepath.Dir(filepath.Clean(dir))
		if err := os.WriteFile(markerPath, []byte("not a marker at all\n"), 0o600); err != nil {
			t.Fatalf("writing the unparsable marker: %v", err)
		}
		before := u2SnapshotAll(t, dir)

		opened, err := OpenWAL(dir, nil)
		if err == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWAL accepted a log with an unparsable unfinished-repair marker")
		}
		if !strings.Contains(err.Error(), markerPath) {
			t.Errorf("OpenWAL error = %v, want it to name %s", err, markerPath)
		}
		fields, ok := u3ErrorFields(err, "WALRepairUnfinishedError")
		if !ok {
			t.Fatalf("OpenWAL error = %v (%T), want *WALRepairUnfinishedError", err, err)
		}
		segment := u3StringField(fields, "Segment")
		offset := u3Int64Field(fields, "Offset")
		gotAside := u3StringField(fields, "AsideDir")
		cause := u3ErrorField(fields, "Cause")
		if segment != "" || offset != 0 || gotAside != "" || cause == nil {
			t.Errorf("unparsable-marker WALRepairUnfinishedError = %s:%d aside %s cause %v, want empty Segment/Offset/AsideDir and a Cause", segment, offset, gotAside, cause)
		}
		marker := u3StringField(fields, "MarkerPath")
		if marker != markerPath {
			t.Errorf("MarkerPath = %q, want %q", marker, markerPath)
		}
		for _, want := range []string{
			"Restore the marker " + markerPath + " first as '<segment> <offset> <aside directory>'",
			"naming the earlier -repair-log run's aside directory beside " + ringDir + ", then run -repair-log again",
			"then run -repair-log again",
			"nothing was changed",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("OpenWAL error = %v, want it to name %q", err, want)
			}
		}
		for _, notWant := range []string{
			"hoarddb-server -repair-log",
			"aside directory beside " + filepath.Dir(markerPath) + ",",
		} {
			if strings.Contains(err.Error(), notWant) {
				t.Errorf("OpenWAL error = %v, want it not to name %q", err, notWant)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
	})
}

// TestWALOpenUnreadableMarkerRefusalNamesTheRestoreFirst pins the open refusal
// for a marker that cannot be read or parsed: it must tell the operator to
// restore the marker first, naming its path and the format, and must not name
// a repair command that RepairWAL refuses while the marker is unreadable.
func TestWALOpenUnreadableMarkerRefusalNamesTheRestoreFirst(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, nil, 3)
	markerPath := filepath.Join(dir, u3RepairMarkerName)
	ringDir := filepath.Dir(filepath.Clean(dir))
	if err := os.WriteFile(markerPath, []byte("garbage\n"), 0o600); err != nil {
		t.Fatalf("writing the unreadable marker: %v", err)
	}
	before := u2SnapshotAll(t, dir)

	opened, err := OpenWAL(dir, nil)
	if err == nil {
		closeWAL(t, opened)
		t.Fatal("OpenWAL accepted a log with an unreadable unfinished-repair marker")
	}
	for _, want := range []string{
		"Restore the marker " + markerPath + " first as '<segment> <offset> <aside directory>'",
		"naming the earlier -repair-log run's aside directory beside " + ringDir + ", then run -repair-log again",
		"then run -repair-log again",
		"nothing was changed",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("OpenWAL error = %v, want it to name %q", err, want)
		}
	}
	for _, notWant := range []string{
		"hoarddb-server -repair-log",
		"-repair-log wal_",
		"aside directory beside " + filepath.Dir(markerPath) + ",",
	} {
		if strings.Contains(err.Error(), notWant) {
			t.Errorf("OpenWAL error = %v, want it not to name %q", err, notWant)
		}
	}
	u2RequireSnapshotUnchanged(t, dir, before)
}

// u3B2Fixture is a log with two later segments above a mid-segment damage.
type u3B2Fixture struct {
	names            []string
	damaged          []byte
	damageSegment    string
	damageOffset     int64
	originals        map[string][]byte
	chainBefore      []byte
	lastDiscardedSeq uint64
}

// u3NewB2Fixture writes three segments by one lifetime, damages the second
// entry of segment 1 (a mid-segment entry with whole frames after it), and
// records the originals and the chain file.
func u3NewB2Fixture(t *testing.T, ringDir, dir string) u3B2Fixture {
	t.Helper()
	names, raws, seqs, offsets := writeRepairSegmentedLog(t, dir, nil, 3)
	if len(names) != 3 {
		t.Fatalf("the fixture wrote %d segments, want 3", len(names))
	}
	if len(offsets) < 3 {
		t.Fatalf("%s holds %d entries, want at least 3", names[0], len(offsets))
	}
	damaged := append([]byte(nil), raws[0]...)
	damaged[offsets[1]+20] ^= 0xff
	if err := os.WriteFile(filepath.Join(dir, names[0]), damaged, 0o600); err != nil {
		t.Fatalf("writing damaged %s: %v", names[0], err)
	}
	originals := map[string][]byte{names[0]: damaged}
	for i := 1; i < len(names); i++ {
		originals[names[i]] = raws[i]
	}
	chainBefore, err := os.ReadFile(filepath.Join(dir, walIncarnationFile))
	if err != nil {
		t.Fatalf("reading %s: %v", walIncarnationFile, err)
	}
	return u3B2Fixture{
		names:            names,
		damaged:          damaged,
		damageSegment:    names[0],
		damageOffset:     int64(offsets[1]),
		originals:        originals,
		chainBefore:      chainBefore,
		lastDiscardedSeq: seqs[len(seqs)-1],
	}
}

// TestWALRepairCopiesTheOriginalAsideBeforeItCuts: at every seam from the
// marker on, the open refuses with WALRepairUnfinishedError, the original
// segment and incarnation.bson sit byte for byte in the aside copy, and a
// rerun completes using a new aside directory. Rev 4 adds a crash after
// moving every later segment of an unreadable lower tail but before the cut
// (the rerun finds no damage, removes the marker, and the next open cuts at
// the same offset) and checks the failure after the marker says to run the
// same command again. Break: swap steps 6 and 9; drop the marker.
func TestWALRepairCopiesTheOriginalAsideBeforeItCuts(t *testing.T) {
	seams := []string{
		"after step 6",
		"after step 6a",
		"between step 8 renames",
		"after step 8",
		"before step 10",
	}
	for _, seam := range seams {
		t.Run(seam, func(t *testing.T) {
			ringDir, dir := newRepairRingDir(t)
			fixture := u3NewB2Fixture(t, ringDir, dir)

			errStop := errors.New("simulated stop " + seam)
			previousSys := walSyscallsAtOpen
			previousRename := renameFile
			sysCalls := 0
			restore := func() {
				walSyscallsAtOpen = previousSys
				renameFile = previousRename
			}
			t.Cleanup(restore)
			switch seam {
			case "after step 6":
				walSyscallsAtOpen = func() walSyscalls {
					sys := previousSys()
					realSync := sys.fsync
					sys.fsync = func(file *os.File) error {
						if strings.Contains(file.Name(), "wal-repair-") && filepath.Base(file.Name()) == "discarded.txt" {
							return errStop
						}
						return realSync(file)
					}
					return sys
				}
			case "after step 6a":
				renameFile = func(oldPath, newPath string) error {
					if filepath.Base(newPath) == walIncarnationFile && filepath.Clean(filepath.Dir(newPath)) == filepath.Clean(dir) {
						return errStop
					}
					return previousRename(oldPath, newPath)
				}
			case "between step 8 renames":
				walSyscallsAtOpen = func() walSyscalls {
					sys := previousSys()
					real := sys.rename
					sys.rename = func(oldPath, newPath string) error {
						sysCalls++
						if sysCalls == 2 {
							return errStop
						}
						return real(oldPath, newPath)
					}
					return sys
				}
			case "after step 8":
				walSyscallsAtOpen = func() walSyscalls {
					sys := previousSys()
					real := sys.syncDir
					sys.syncDir = func(dirPath string) error {
						if filepath.Clean(dirPath) == filepath.Clean(dir) {
							if err := real(dirPath); err != nil {
								return err
							}
							return errStop
						}
						return real(dirPath)
					}
					return sys
				}
			case "before step 10":
				walSyscallsAtOpen = func() walSyscalls {
					sys := previousSys()
					realRemove := sys.remove
					sys.remove = func(path string) error {
						if filepath.Base(path) == u3RepairMarkerName {
							return errStop
						}
						return realRemove(path)
					}
					return sys
				}
			}

			var stdout bytes.Buffer
			_, err := RepairWAL(dir, nil, RepairRequest{
				Segment: fixture.damageSegment,
				Offset:  fixture.damageOffset,
				Output:  &stdout,
			})
			restore()
			if !errors.Is(err, errStop) {
				t.Fatalf("RepairWAL with a fault %s: error = %v, want the simulated stop %v", seam, err, errStop)
			}
			var incompleteAside string
			incompleteFound := false
			if seam == "after step 6a" {
				fields, ok := u3ErrorFields(err, "WALRepairIncompleteError")
				if !ok {
					t.Fatalf("the failure after the marker = %v (%T), want *WALRepairIncompleteError", err, err)
				}
				incompleteFound = true
				incompleteAside = u3StringField(fields, "AsideDir")
				if !strings.Contains(err.Error(), "same command again") {
					t.Errorf("the failure after the marker = %q, want it to say to run the same command again", err)
				}
			}

			asideDirs := repairAsideDirs(t, ringDir)
			if len(asideDirs) != 1 {
				t.Fatalf("the faulted repair created %d aside directories, want 1: %v", len(asideDirs), asideDirs)
			}
			firstAside := asideDirs[0]
			if incompleteFound && incompleteAside != firstAside {
				t.Errorf("WALRepairIncompleteError.AsideDir = %q, want %q", incompleteAside, firstAside)
			}
			requireRepairAsideDirMode(t, firstAside)
			requireRepairAsideCopy(t, firstAside, fixture.names[0], fixture.damaged, 0o600)
			requireRepairAsideCopy(t, firstAside, walIncarnationFile, fixture.chainBefore, 0o600)
			discardInfo, statErr := os.Stat(filepath.Join(firstAside, "discarded.txt"))
			if statErr != nil {
				t.Fatalf("the aside directory has no discarded.txt: %v", statErr)
			}
			if perm := discardInfo.Mode().Perm(); perm != 0o600 {
				t.Errorf("discarded.txt has mode %04o, want 0600", perm)
			}

			markerPath := filepath.Join(dir, u3RepairMarkerName)
			markerWritten := seam != "after step 6"
			if markerWritten {
				if _, markerErr := os.Stat(markerPath); markerErr != nil {
					t.Fatalf("the faulted repair %s left no repair marker: %v", seam, markerErr)
				}
				beforeOpen := u2SnapshotAll(t, dir)
				opened, openErr := OpenWAL(dir, nil)
				if openErr == nil {
					closeWAL(t, opened)
					t.Fatalf("the node's open accepted the log after a fault %s while the marker stood", seam)
				}
				fields, ok := u3ErrorFields(openErr, "WALRepairUnfinishedError")
				if !ok {
					t.Fatalf("the node's open after a fault %s = %v (%T), want *WALRepairUnfinishedError", seam, openErr, openErr)
				}
				if gotMarker := u3StringField(fields, "MarkerPath"); gotMarker != markerPath {
					t.Errorf("WALRepairUnfinishedError.MarkerPath = %q, want %q", gotMarker, markerPath)
				}
				u2RequireSnapshotUnchanged(t, dir, beforeOpen)
			} else if _, markerErr := os.Stat(markerPath); !errors.Is(markerErr, os.ErrNotExist) {
				t.Fatalf("the faulted repair after step 6 left a marker: %v", markerErr)
			}

			movedLater := 0
			switch seam {
			case "between step 8 renames":
				movedLater = 1
			case "after step 8", "before step 10":
				movedLater = len(fixture.names) - 1
			}
			for i := 1; i < len(fixture.names); i++ {
				name := fixture.names[i]
				walPath := filepath.Join(dir, name)
				asidePath := filepath.Join(firstAside, name)
				moved := i >= len(fixture.names)-movedLater
				if moved {
					if _, statErr := os.Stat(walPath); !errors.Is(statErr, os.ErrNotExist) {
						t.Errorf("the moved later segment %s is still in the WAL directory (stat error %v)", name, statErr)
					}
					requireRepairAsideCopy(t, firstAside, name, fixture.originals[name], 0o600)
				} else {
					requireUnchangedSegment(t, dir, name, fixture.originals[name])
					if _, statErr := os.Stat(asidePath); !errors.Is(statErr, os.ErrNotExist) {
						t.Errorf("the later segment %s was moved aside before its turn (stat error %v)", name, statErr)
					}
				}
			}

			if seam == "before step 10" {
				after, readErr := os.ReadFile(filepath.Join(dir, fixture.names[0]))
				if readErr != nil {
					t.Fatalf("reading the damaged segment after the completed cut: %v", readErr)
				}
				if !bytes.Equal(after, fixture.damaged[:fixture.damageOffset]) {
					t.Errorf("the completed cut left %d bytes of the damaged segment, want %d", len(after), fixture.damageOffset)
				}
				if _, rerunErr := RepairWAL(dir, nil, RepairRequest{
					Segment: fixture.damageSegment,
					Offset:  fixture.damageOffset,
				}); !errors.Is(rerunErr, ErrWALNothingToRepair) {
					t.Fatalf("RepairWAL rerun after the completed cut = %v, want %v", rerunErr, ErrWALNothingToRepair)
				}
				if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
					t.Errorf("the rerun left the repair marker: %v", statErr)
				}
				if got := repairAsideDirs(t, ringDir); len(got) != 1 {
					t.Errorf("the rerun after the completed cut created aside directories: %v", got)
				}
				opened, openErr := OpenWAL(dir, nil)
				if openErr != nil {
					t.Fatalf("the node's open after the rerun: %v", openErr)
				}
				seq, appendErr := opened.Append("docs", OpInsert, []byte("after-repair"), []byte("value"))
				closeWAL(t, opened)
				if appendErr != nil {
					t.Fatalf("Append after the rerun: %v", appendErr)
				}
				if seq <= fixture.lastDiscardedSeq {
					t.Errorf("the append after the rerun is sequence %d, want above the discarded %d", seq, fixture.lastDiscardedSeq)
				}
				return
			}

			after, readErr := os.ReadFile(filepath.Join(dir, fixture.names[0]))
			if readErr != nil {
				t.Fatalf("reading the damaged segment after the fault %s: %v", seam, readErr)
			}
			if !bytes.Equal(after, fixture.damaged) {
				t.Errorf("the faulted repair %s changed the damaged segment before the cut", seam)
			}

			var rerunOut bytes.Buffer
			if _, err := RepairWAL(dir, nil, RepairRequest{
				Segment: fixture.damageSegment,
				Offset:  fixture.damageOffset,
				Output:  &rerunOut,
			}); err != nil {
				t.Fatalf("RepairWAL rerun after the fault %s: %v", seam, err)
			}
			after, readErr = os.ReadFile(filepath.Join(dir, fixture.names[0]))
			if readErr != nil {
				t.Fatalf("reading the damaged segment after the rerun: %v", readErr)
			}
			if !bytes.Equal(after, fixture.damaged[:fixture.damageOffset]) {
				t.Errorf("the rerun cut the damaged segment to %d bytes, want the first damage at %d", len(after), fixture.damageOffset)
			}
			for _, name := range fixture.names[1:] {
				if _, statErr := os.Stat(filepath.Join(dir, name)); !errors.Is(statErr, os.ErrNotExist) {
					t.Errorf("the later segment %s is still in the WAL directory after the rerun", name)
				}
			}
			asideDirs = repairAsideDirs(t, ringDir)
			if len(asideDirs) != 2 {
				t.Fatalf("the rerun left %d aside directories, want 2: %v", len(asideDirs), asideDirs)
			}
			requireLaterOriginalsInAsides(t, asideDirs, fixture.names[1:], fixture.originals)
			requireRepairAsideCopy(t, firstAside, fixture.names[0], fixture.damaged, 0o600)
			requireRepairAsideCopy(t, firstAside, walIncarnationFile, fixture.chainBefore, 0o600)
			if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the rerun left the repair marker: %v", statErr)
			}

			opened, openErr := OpenWAL(dir, nil)
			if openErr != nil {
				t.Fatalf("the node's open after the rerun: %v", openErr)
			}
			seq, appendErr := opened.Append("docs", OpInsert, []byte("after-repair"), []byte("value"))
			closeWAL(t, opened)
			if appendErr != nil {
				t.Fatalf("Append after the rerun: %v", appendErr)
			}
			if seq <= fixture.lastDiscardedSeq {
				t.Errorf("the append after the rerun is sequence %d, want above the discarded %d", seq, fixture.lastDiscardedSeq)
			}
		})
	}

	t.Run("unreadable lower tail moved before cut", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		names, raws, _, offsets := writeRepairSegmentedLog(t, dir, nil, 3)
		if len(names) != 3 || len(offsets) < 3 {
			t.Fatalf("the fixture wrote %d segments with %d entries in segment 1, want 3 and at least 3", len(names), len(offsets))
		}
		lastOffset := offsets[len(offsets)-1]
		damaged := append([]byte(nil), raws[0]...)
		damaged[lastOffset+20] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, names[0]), damaged, 0o600); err != nil {
			t.Fatalf("writing damaged %s: %v", names[0], err)
		}
		originals := map[string][]byte{names[0]: damaged, names[1]: raws[1], names[2]: raws[2]}
		chainBefore, err := os.ReadFile(filepath.Join(dir, walIncarnationFile))
		if err != nil {
			t.Fatalf("reading %s: %v", walIncarnationFile, err)
		}

		errStop := errors.New("simulated crash before the cut")
		previousSys := walSyscallsAtOpen
		walSyscallsAtOpen = func() walSyscalls {
			sys := previousSys()
			sys.ftruncate = func(*os.File, int64) error { return errStop }
			return sys
		}
		restore := func() { walSyscallsAtOpen = previousSys }
		t.Cleanup(restore)
		_, err = RepairWAL(dir, nil, RepairRequest{
			Segment: names[0],
			Offset:  int64(lastOffset),
		})
		restore()
		if !errors.Is(err, errStop) {
			t.Fatalf("RepairWAL before the cut = %v, want %v", err, errStop)
		}
		asideDirs := repairAsideDirs(t, ringDir)
		if len(asideDirs) != 1 {
			t.Fatalf("the crashed repair created %d aside directories, want 1: %v", len(asideDirs), asideDirs)
		}
		requireLaterOriginalsInAsides(t, asideDirs, names[1:], originals)
		for _, name := range names[1:] {
			if _, statErr := os.Stat(filepath.Join(dir, name)); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the later segment %s is still in the WAL directory before the cut", name)
			}
		}
		if _, markerErr := os.Stat(filepath.Join(dir, u3RepairMarkerName)); markerErr != nil {
			t.Fatalf("the crashed repair left no repair marker: %v", markerErr)
		}
		// The original segment is now the newest and its unreadable tail has
		// nothing whole after it.
		beforeRerun := u2SnapshotAll(t, dir)
		opened, openErr := OpenWAL(dir, nil)
		if openErr == nil {
			closeWAL(t, opened)
			t.Fatal("OpenWAL accepted the log while the interrupted repair's marker stood")
		}
		if _, ok := u3ErrorFields(openErr, "WALRepairUnfinishedError"); !ok {
			t.Fatalf("OpenWAL while the interrupted repair's marker stood = %v (%T), want *WALRepairUnfinishedError", openErr, openErr)
		}
		u2RequireSnapshotUnchanged(t, dir, beforeRerun)

		_, rerunErr := RepairWAL(dir, nil, RepairRequest{
			Segment: names[0],
			Offset:  int64(lastOffset),
		})
		if !errors.Is(rerunErr, ErrWALNothingToRepair) {
			t.Fatalf("RepairWAL rerun finding no damage and a marker = %v, want %v", rerunErr, ErrWALNothingToRepair)
		}
		if !strings.Contains(rerunErr.Error(), "is complete") {
			t.Errorf("the rerun's message = %q, want it to say the interrupted repair is complete", rerunErr)
		}
		if _, markerErr := os.Stat(filepath.Join(dir, u3RepairMarkerName)); !errors.Is(markerErr, os.ErrNotExist) {
			t.Errorf("the rerun left the repair marker: %v", markerErr)
		}
		opened, openErr = OpenWAL(dir, nil)
		if openErr != nil {
			t.Fatalf("OpenWAL after the rerun: %v", openErr)
		}
		recovery := opened.Recovery()
		closeWAL(t, opened)
		if recovery == nil || recovery.RecoveredTo != int64(lastOffset) || recovery.Segment != 1 {
			t.Errorf("Recovery() = %+v, want segment 1 cut at offset %d", recovery, lastOffset)
		}
		after, readErr := os.ReadFile(filepath.Join(dir, names[0]))
		if readErr != nil {
			t.Fatalf("reading segment 1 after the next open: %v", readErr)
		}
		if len(after) != lastOffset {
			t.Errorf("segment 1 is %d bytes after the next open, want %d (the original damage offset)", len(after), lastOffset)
		}
		if len(chainBefore) == 0 || len(asideDirs) != 1 {
			t.Fatalf("unexpected fixture state: chain %d bytes, asides %v", len(chainBefore), asideDirs)
		}
	})
}

// TestWALOpenCutsATornFirstFrameInTheNewestSegment: in the newest segment, a
// partial first frame or a checksum-failed only entry is a torn tail, cut at
// open, not damage.
func TestWALOpenCutsATornFirstFrameInTheNewestSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			t.Run("partial first header", func(t *testing.T) {
				dir := t.TempDir()
				raw := writeLog(t, dir, keys, 5)
				path := segmentFilePath(dir, 1)
				torn := append([]byte(nil), raw[:WALSegmentHeaderLen+5]...)
				if err := os.WriteFile(path, torn, 0o600); err != nil {
					t.Fatalf("writing the torn segment: %v", err)
				}
				w, err := OpenWAL(dir, keys)
				if err != nil {
					t.Fatalf("OpenWAL on a torn first frame of the newest segment = %v, want the tail cut", err)
				}
				defer closeWAL(t, w)
				if got := w.LastSequence(); got != 0 {
					t.Errorf("LastSequence() = %d, want 0", got)
				}
				recovery := w.Recovery()
				if recovery == nil || recovery.Segment != 1 || recovery.RecoveredTo != int64(WALSegmentHeaderLen) || recovery.DroppedBytes != nonZeroExtent(torn[WALSegmentHeaderLen:]) {
					t.Errorf("Recovery() = %+v, want segment 1 cut to %d dropping %d bytes", recovery, WALSegmentHeaderLen, nonZeroExtent(torn[WALSegmentHeaderLen:]))
				}
				after, readErr := os.ReadFile(path)
				if readErr != nil {
					t.Fatalf("reading the cut segment: %v", readErr)
				}
				if len(after) != WALSegmentHeaderLen {
					t.Errorf("the segment is %d bytes after the open, want %d", len(after), WALSegmentHeaderLen)
				}
			})
			t.Run("checksum-failed only entry", func(t *testing.T) {
				dir := t.TempDir()
				raw := writeLog(t, dir, keys, 1)
				offsets, _ := entryOffsetsOf(t, raw)
				if len(offsets) != 1 {
					t.Fatalf("entryOffsetsOf found %d entries, want 1", len(offsets))
				}
				damaged := append([]byte(nil), raw...)
				damaged[offsets[0]+20] ^= 0xff
				path := segmentFilePath(dir, 1)
				if err := os.WriteFile(path, damaged, 0o600); err != nil {
					t.Fatalf("writing the damaged segment: %v", err)
				}
				w, err := OpenWAL(dir, keys)
				if err != nil {
					t.Fatalf("OpenWAL on a checksum-failed only entry of the newest segment = %v, want the tail cut", err)
				}
				defer closeWAL(t, w)
				if got := w.LastSequence(); got != 0 {
					t.Errorf("LastSequence() = %d, want 0", got)
				}
				recovery := w.Recovery()
				if recovery == nil || recovery.Segment != 1 || recovery.RecoveredTo != int64(WALSegmentHeaderLen) {
					t.Errorf("Recovery() = %+v, want segment 1 cut to %d", recovery, WALSegmentHeaderLen)
				}
				after, readErr := os.ReadFile(path)
				if readErr != nil {
					t.Fatalf("reading the cut segment: %v", readErr)
				}
				if len(after) != WALSegmentHeaderLen {
					t.Errorf("the segment is %d bytes after the open, want %d", len(after), WALSegmentHeaderLen)
				}
			})
		})
	}
}

// TestWALRepairRerunRefusesWhenTheEarlierAsideCannotBeChecked pins the
// earlier-aside lookup: a stat failure other than not-exist, or a path that
// exists but is not a directory, must refuse naming the aside path instead of
// dropping the earlier aside and repairing without it.
// Break: ignore every stat error and a non-directory result.
func TestWALRepairRerunRefusesWhenTheEarlierAsideCannotBeChecked(t *testing.T) {
	for _, tc := range []struct {
		name    string
		badPath func(ringDir string) string
	}{
		{
			name: "stat error other than not-exist",
			badPath: func(ringDir string) string {
				blocker := filepath.Join(ringDir, "not-a-directory")
				if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
					t.Fatalf("writing the blocking file: %v", err)
				}
				return filepath.Join(blocker, "wal-repair-earlier")
			},
		},
		{
			name: "aside path is not a directory",
			badPath: func(ringDir string) string {
				blocker := filepath.Join(ringDir, "not-a-directory")
				if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
					t.Fatalf("writing the blocking file: %v", err)
				}
				return blocker
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ringDir, dir := newRepairRingDir(t)
			names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
			damagedName := names[1]
			damaged := append([]byte(nil), raws[1]...)
			damaged[WALSegmentHeaderLen+3] ^= 0xff
			if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
				t.Fatalf("writing damaged %s: %v", damagedName, err)
			}
			asidePath := tc.badPath(ringDir)
			u3WriteMarker(t, dir, damagedName, int64(WALSegmentHeaderLen), asidePath)
			before := u2SnapshotAll(t, dir)

			_, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			if err == nil {
				t.Fatal("RepairWAL repaired the log without checking the earlier repair aside")
			}
			for _, want := range []string{"cannot check the earlier repair aside directory", asidePath, "Restore the marker", "nothing was changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("RepairWAL error = %q, want it to name %q", err, want)
				}
			}
			u2RequireSnapshotUnchanged(t, dir, before)
			if got := repairAsideDirs(t, ringDir); len(got) != 0 {
				t.Errorf("the refused repair created aside directories %v, want none", got)
			}
		})
	}

	t.Run("aside removed after its moves", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
		damagedName := names[1]
		damaged := append([]byte(nil), raws[1]...)
		damaged[WALSegmentHeaderLen+3] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
			t.Fatalf("writing damaged %s: %v", damagedName, err)
		}

		errStop := errors.New("simulated stop after the later segments moved")
		previousSys := walSyscallsAtOpen
		walSyscallsAtOpen = func() walSyscalls {
			sys := previousSys()
			sys.ftruncate = func(*os.File, int64) error { return errStop }
			return sys
		}
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: damagedName,
			Offset:  int64(WALSegmentHeaderLen),
		})
		walSyscallsAtOpen = previousSys
		if !errors.Is(err, errStop) {
			t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
		}
		asides := repairAsideDirs(t, ringDir)
		if len(asides) != 1 {
			t.Fatalf("the interrupted repair created %d aside directories, want 1: %v", len(asides), asides)
		}
		asidePath := asides[0]
		if err := os.RemoveAll(asidePath); err != nil {
			t.Fatalf("removing the earlier repair aside %s: %v", asidePath, err)
		}
		markerPath := filepath.Join(dir, u3RepairMarkerName)
		before := u2SnapshotAll(t, dir)

		_, err = RepairWAL(dir, nil, RepairRequest{
			Segment: damagedName,
			Offset:  int64(WALSegmentHeaderLen),
		})
		if err == nil {
			t.Fatal("RepairWAL repaired the log with the earlier repair aside directory missing")
		}
		for _, want := range []string{"cannot check the earlier repair aside directory", asidePath, markerPath, "Restore", "nothing was changed"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to name %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		if got := repairAsideDirs(t, ringDir); len(got) != 0 {
			t.Errorf("the refused repair created aside directories %v, want none", got)
		}
	})
}

// TestWALRepairRerunWithAnUnreadableMarkerRefuses pins the fail-closed rerun:
// when the repair marker exists but cannot be read, the rerun cannot know the
// earlier run's aside directory, so it must refuse without changing any file
// instead of dropping the later segments that aside holds from its listing.
// Break: proceed with an empty prior aside (LaterSegments undercounts and the
// marker is overwritten and removed).
func TestWALRepairRerunWithAnUnreadableMarkerRefuses(t *testing.T) {
	for _, seam := range []string{"after all later segments moved", "between later segment renames"} {
		t.Run(seam, func(t *testing.T) {
			ringDir, dir := newRepairRingDir(t)
			names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
			damagedName := names[1]
			damaged := append([]byte(nil), raws[1]...)
			damaged[WALSegmentHeaderLen+3] ^= 0xff
			if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
				t.Fatalf("writing damaged %s: %v", damagedName, err)
			}

			errStop := errors.New("simulated stop " + seam)
			previousSys := walSyscallsAtOpen
			walSyscallsAtOpen = func() walSyscalls {
				sys := previousSys()
				if seam == "after all later segments moved" {
					sys.ftruncate = func(*os.File, int64) error { return errStop }
					return sys
				}
				calls := 0
				real := sys.rename
				sys.rename = func(oldPath, newPath string) error {
					calls++
					if calls == 2 {
						return errStop
					}
					return real(oldPath, newPath)
				}
				return sys
			}
			_, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			walSyscallsAtOpen = previousSys
			if !errors.Is(err, errStop) {
				t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
			}
			asides := repairAsideDirs(t, ringDir)
			if len(asides) != 1 {
				t.Fatalf("the interrupted repair created %d aside directories, want 1: %v", len(asides), asides)
			}
			firstAside := asides[0]

			markerPath := filepath.Join(dir, u3RepairMarkerName)
			garbage := []byte("garbage the parser refuses\n")
			if err := os.WriteFile(markerPath, garbage, 0o600); err != nil {
				t.Fatalf("corrupting the repair marker: %v", err)
			}
			before := u2SnapshotAll(t, dir)
			_, rerunErr := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			if rerunErr == nil {
				t.Fatal("RepairWAL reran with an unreadable repair marker")
			}
			if !strings.Contains(rerunErr.Error(), markerPath) {
				t.Errorf("rerun error = %q, want it to name %s", rerunErr, markerPath)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
			if got := repairAsideDirs(t, ringDir); len(got) != 1 || filepath.Clean(got[0]) != filepath.Clean(firstAside) {
				t.Errorf("the refused rerun left aside directories %v, want only %s", got, firstAside)
			}
		})
	}

	t.Run("completed cut", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
		damagedName := names[1]
		damaged := append([]byte(nil), raws[1]...)
		damaged[WALSegmentHeaderLen+3] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
			t.Fatalf("writing damaged %s: %v", damagedName, err)
		}

		errStop := errors.New("simulated stop before removing the marker")
		previousSys := walSyscallsAtOpen
		walSyscallsAtOpen = func() walSyscalls {
			sys := previousSys()
			realRemove := sys.remove
			sys.remove = func(path string) error {
				if filepath.Base(path) == u3RepairMarkerName {
					return errStop
				}
				return realRemove(path)
			}
			return sys
		}
		_, err := RepairWAL(dir, nil, RepairRequest{
			Segment: damagedName,
			Offset:  int64(WALSegmentHeaderLen),
		})
		walSyscallsAtOpen = previousSys
		if !errors.Is(err, errStop) {
			t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
		}
		if got := repairAsideDirs(t, ringDir); len(got) != 1 {
			t.Fatalf("the interrupted repair created %d aside directories, want 1: %v", len(got), got)
		}

		markerPath := filepath.Join(dir, u3RepairMarkerName)
		garbage := []byte("garbage the parser refuses\n")
		if err := os.WriteFile(markerPath, garbage, 0o600); err != nil {
			t.Fatalf("corrupting the repair marker: %v", err)
		}
		before := u2SnapshotAll(t, dir)
		_, rerunErr := RepairWAL(dir, nil, RepairRequest{
			Segment: damagedName,
			Offset:  int64(WALSegmentHeaderLen),
		})
		if rerunErr == nil || errors.Is(rerunErr, ErrWALNothingToRepair) {
			t.Fatalf("RepairWAL rerun after a completed cut with an unreadable marker = %v, want a refusal", rerunErr)
		}
		if !strings.Contains(rerunErr.Error(), markerPath) {
			t.Errorf("rerun error = %q, want it to name %s", rerunErr, markerPath)
		}
		u2RequireSnapshotUnchanged(t, dir, before)
	})
}

// TestWALRepairRerunKeepsTheEarlierAsideOnRecord: a rerun after an interrupted
// repair keeps the first run's aside directory on record, names it in the
// result and counts every later segment moved across the runs.
func TestWALRepairRerunKeepsTheEarlierAsideOnRecord(t *testing.T) {
	for _, seam := range []string{"after all later segments moved", "between later segment renames"} {
		t.Run(seam, func(t *testing.T) {
			ringDir, dir := newRepairRingDir(t)
			names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
			originals := make(map[string][]byte, len(names))
			for i, name := range names {
				originals[name] = raws[i]
			}
			damagedName := names[1]
			damaged := append([]byte(nil), raws[1]...)
			damaged[WALSegmentHeaderLen+3] ^= 0xff
			originals[damagedName] = damaged
			if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
				t.Fatalf("writing damaged %s: %v", damagedName, err)
			}

			errStop := errors.New("simulated stop " + seam)
			previousSys := walSyscallsAtOpen
			walSyscallsAtOpen = func() walSyscalls {
				sys := previousSys()
				if seam == "after all later segments moved" {
					sys.ftruncate = func(*os.File, int64) error { return errStop }
					return sys
				}
				calls := 0
				real := sys.rename
				sys.rename = func(oldPath, newPath string) error {
					calls++
					if calls == 2 {
						return errStop
					}
					return real(oldPath, newPath)
				}
				return sys
			}
			_, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			walSyscallsAtOpen = previousSys
			if !errors.Is(err, errStop) {
				t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
			}
			asides := repairAsideDirs(t, ringDir)
			if len(asides) != 1 {
				t.Fatalf("the interrupted repair created %d aside directories, want 1: %v", len(asides), asides)
			}
			firstAside := asides[0]

			res, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			if err != nil {
				t.Fatalf("rerun RepairWAL: %v", err)
			}
			if res.LaterSegments != 2 {
				t.Errorf("rerun LaterSegments = %d, want 2 (all later segments moved across the runs)", res.LaterSegments)
			}
			if filepath.Clean(res.AsideDir) != filepath.Clean(firstAside) {
				t.Errorf("rerun AsideDir = %q, want the first run's aside %q that holds the later segments", res.AsideDir, firstAside)
			}
			requireLaterOriginalsInAsides(t, repairAsideDirs(t, ringDir), names[2:], originals)
			requireRepairAsideCopy(t, firstAside, names[2], originals[names[2]], 0o600)
			requireRepairAsideCopy(t, firstAside, names[3], originals[names[3]], 0o600)
			if _, statErr := os.Stat(filepath.Join(dir, u3RepairMarkerName)); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the rerun left the repair marker: %v", statErr)
			}
		})
	}
}

// TestWALRepairRerunListsEveryDiscardedFrameOnce pins the rerun's listing
// against a crash after later segments moved: the rerun lists every whole
// frame from the first damage to the end of the log, including the frames in
// segments the first run already moved aside, writes them to discarded.txt,
// and names the moved segments in the listing.
// Break: list only the segments still in the WAL directory.
func TestWALRepairRerunListsEveryDiscardedFrameOnce(t *testing.T) {
	for _, seam := range []string{"after all later segments moved", "between later segment renames"} {
		t.Run(seam, func(t *testing.T) {
			_, dir := newRepairRingDir(t)
			names, raws, seqs, seg1Offsets := writeRepairSegmentedLog(t, dir, nil, 4)
			damagedName := names[1]
			damaged := append([]byte(nil), raws[1]...)
			damaged[WALSegmentHeaderLen+3] ^= 0xff
			if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
				t.Fatalf("writing damaged %s: %v", damagedName, err)
			}
			firstDiscarded := len(seg1Offsets)
			if firstDiscarded >= len(seqs) {
				t.Fatalf("segment 1 holds %d entries of %d appended, want a later segment with the damage", len(seg1Offsets), len(seqs))
			}
			want := seqs[firstDiscarded+1:]

			errStop := errors.New("simulated stop " + seam)
			previousSys := walSyscallsAtOpen
			walSyscallsAtOpen = func() walSyscalls {
				sys := previousSys()
				if seam == "after all later segments moved" {
					sys.ftruncate = func(*os.File, int64) error { return errStop }
					return sys
				}
				calls := 0
				real := sys.rename
				sys.rename = func(oldPath, newPath string) error {
					calls++
					if calls == 2 {
						return errStop
					}
					return real(oldPath, newPath)
				}
				return sys
			}
			_, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
			})
			walSyscallsAtOpen = previousSys
			if !errors.Is(err, errStop) {
				t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
			}

			var out bytes.Buffer
			res, err := RepairWAL(dir, nil, RepairRequest{
				Segment: damagedName,
				Offset:  int64(WALSegmentHeaderLen),
				Output:  &out,
			})
			if err != nil {
				t.Fatalf("rerun RepairWAL: %v", err)
			}
			u3RequireFrameSeqs(t, res, want)
			for _, seq := range want {
				line := fmt.Sprintf("discard sequence %d: ", seq)
				if strings.Count(out.String(), line) != 1 {
					t.Errorf("listing names sequence %d %d times, want once:\n%s", seq, strings.Count(out.String(), line), out.String())
				}
			}
			discarded, err := os.ReadFile(res.DiscardedFile)
			if err != nil {
				t.Fatalf("reading the rerun's %s: %v", res.DiscardedFile, err)
			}
			if string(discarded) != out.String() {
				t.Errorf("discarded.txt differs from the rerun's listing: %q, want %q", string(discarded), out.String())
			}
			if res.LaterSegments != 2 {
				t.Errorf("rerun LaterSegments = %d, want 2 (all later segments moved across the runs)", res.LaterSegments)
			}
			if res.SkipThrough < want[len(want)-1] {
				t.Errorf("rerun SkipThrough = %d, want at least the highest discarded sequence %d", res.SkipThrough, want[len(want)-1])
			}
		})
	}
}

// TestWALRepairRerunCompletionNamesTheAside pins the completion path of a
// rerun: when an interrupted repair already moved every later segment aside
// and no damage remains, removing the marker must not lose the only record of
// the aside directory. The completion message names the aside and its
// discarded list, keeps the aside, and the next open succeeds.
// Break: remove the marker and return a message that names neither path.
func TestWALRepairRerunCompletionNamesTheAside(t *testing.T) {
	ringDir, dir := newRepairRingDir(t)
	names, raws, _, _ := writeRepairSegmentedLog(t, dir, nil, 4)
	damagedName := names[1]
	offsets, _ := entryOffsetsOf(t, raws[1])
	if len(offsets) == 0 {
		t.Fatalf("%s holds no entry to damage", damagedName)
	}
	lastOffset := offsets[len(offsets)-1]
	if lastOffset+20 >= len(raws[1]) {
		t.Fatalf("%s's last entry at offset %d is too short to damage at +20", damagedName, lastOffset)
	}
	damaged := append([]byte(nil), raws[1]...)
	damaged[lastOffset+20] ^= 0xff
	if err := os.WriteFile(filepath.Join(dir, damagedName), damaged, 0o600); err != nil {
		t.Fatalf("writing damaged %s: %v", damagedName, err)
	}

	errStop := errors.New("simulated stop before the cut")
	previousSys := walSyscallsAtOpen
	walSyscallsAtOpen = func() walSyscalls {
		sys := previousSys()
		sys.ftruncate = func(*os.File, int64) error { return errStop }
		return sys
	}
	_, err := RepairWAL(dir, nil, RepairRequest{
		Segment: damagedName,
		Offset:  int64(lastOffset),
	})
	walSyscallsAtOpen = previousSys
	if !errors.Is(err, errStop) {
		t.Fatalf("first RepairWAL = %v, want the simulated stop %v", err, errStop)
	}
	asides := repairAsideDirs(t, ringDir)
	if len(asides) != 1 {
		t.Fatalf("the interrupted repair created %d aside directories, want 1: %v", len(asides), asides)
	}
	aside := asides[0]
	discardedPath := filepath.Join(aside, "discarded.txt")
	if _, statErr := os.Stat(discardedPath); statErr != nil {
		t.Fatalf("the interrupted repair left no %s: %v", discardedPath, statErr)
	}

	_, rerunErr := RepairWAL(dir, nil, RepairRequest{
		Segment: damagedName,
		Offset:  int64(lastOffset),
	})
	if !errors.Is(rerunErr, ErrWALNothingToRepair) {
		t.Fatalf("rerun RepairWAL = %v, want %v", rerunErr, ErrWALNothingToRepair)
	}
	var complete *walRepairAlreadyCompleteError
	if !errors.As(rerunErr, &complete) {
		t.Fatalf("rerun RepairWAL error = %v (%T), want *walRepairAlreadyCompleteError", rerunErr, rerunErr)
	}
	for _, want := range []string{"is complete", aside, discardedPath, "start the node as usual"} {
		if !strings.Contains(rerunErr.Error(), want) {
			t.Errorf("rerun RepairWAL error = %q, want it to name %q", rerunErr, want)
		}
	}
	if _, statErr := os.Stat(filepath.Join(dir, u3RepairMarkerName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the rerun left the repair marker: %v", statErr)
	}
	if _, statErr := os.Stat(aside); statErr != nil {
		t.Errorf("the rerun removed the aside directory %s: %v", aside, statErr)
	}
	opened, openErr := OpenWAL(dir, nil)
	if openErr != nil {
		t.Fatalf("OpenWAL after the rerun: %v", openErr)
	}
	closeWAL(t, opened)
}
