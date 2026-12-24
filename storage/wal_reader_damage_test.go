package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

// requireFoundByReader checks the exported FoundByReader field through
// reflection so this guard test still compiles and fails by assertion before
// the field exists.
func requireFoundByReader(t *testing.T, damaged *WALDamagedError) {
	t.Helper()
	flag := reflect.ValueOf(damaged).Elem().FieldByName("FoundByReader")
	if !flag.IsValid() || flag.Kind() != reflect.Bool || !flag.Bool() {
		t.Errorf("WALDamagedError.FoundByReader = %v, want the exported bool true", flag)
	}
}

// readerLowerDamageFixture damages segment 1 of a multi-segment plain log in
// one of the ways the reader must refuse, leaving a higher segment whole so
// the open stops at the tail and never inspects the damaged segment.
type readerLowerDamageFixture struct {
	dir            string
	offset         int64
	lastGoodSeq    uint64
	lastGoodOffset int64
	wantReason     string
}

func newReaderLowerDamageFixture(t *testing.T, kind string) readerLowerDamageFixture {
	t.Helper()
	dir := t.TempDir()
	segments := writeSegmentedLog(t, dir, nil, 2)
	raw := append([]byte(nil), segments[0]...)
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) < 3 {
		t.Fatalf("segment 1 holds %d entries, want at least 3", len(offsets))
	}
	if offsets[1]-offsets[0] != offsets[2]-offsets[1] {
		t.Fatalf("SCENARIO NOT REACHED: segment 1 entries have different lengths")
	}
	target := offsets[1]
	fixture := readerLowerDamageFixture{
		dir:            dir,
		offset:         int64(target),
		lastGoodSeq:    1,
		lastGoodOffset: int64(offsets[0]),
	}
	switch kind {
	case "checksum":
		raw[target+20] ^= 0xff
		fixture.wantReason = "checksum"
	case "implausible length":
		word := uint64(uint32(1)) | uint64(0xdeadbeef)<<32
		binary.BigEndian.PutUint64(raw[target:], word)
		fixture.wantReason = "implausible"
	case "ends inside header":
		raw = raw[:target+4]
		fixture.wantReason = "header"
	case "non-rising sequence":
		copy(raw[target:target+offsets[1]-offsets[0]], raw[offsets[0]:offsets[1]])
		fixture.wantReason = "does not rise"
	case "zero word":
		for i := target; i < target+8 && i < len(raw); i++ {
			raw[i] = 0
		}
		fixture.wantReason = "zeros"
	default:
		t.Fatalf("unknown damage kind %q", kind)
	}
	if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
		t.Fatalf("writing damaged segment 1: %v", err)
	}
	return fixture
}

// TestWALReaderRefusesEveryKindOfLowerDamageWithTheCommand: every kind of
// damage the scan knows in a segment below the newest returns
// *WALDamagedError with the repair command, the last good entry, the later
// segment count and bytes, and the chain floor, through ReadFrom and through
// OpenCursor/ReadBatch. Break: return the bare frame or sequence error for a
// lower segment, or forget the reader marker.
func TestWALReaderRefusesEveryKindOfLowerDamageWithTheCommand(t *testing.T) {
	for _, kind := range []string{"checksum", "implausible length", "ends inside header", "non-rising sequence", "zero word"} {
		t.Run(kind, func(t *testing.T) {
			fixture := newReaderLowerDamageFixture(t, kind)
			w, err := OpenWAL(fixture.dir, nil)
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			defer closeWAL(t, w)

			segments := w.listSegments()
			if len(segments) < 2 || segments[0].name != segmentFileName(1) {
				t.Fatalf("the opened log lists %v, want segment 1 below the newest", segments)
			}
			later := len(segments) - 1
			segmentInfo, err := os.Stat(segmentFilePath(fixture.dir, 1))
			if err != nil {
				t.Fatalf("stat segment 1: %v", err)
			}
			discard := segmentInfo.Size() - fixture.offset
			for _, seg := range segments[1:] {
				laterInfo, err := os.Stat(segmentFilePath(fixture.dir, seg.index))
				if err != nil {
					t.Fatalf("stat later segment %s: %v", seg.name, err)
				}
				discard += laterInfo.Size()
			}

			check := func(reader string, readErr error) {
				t.Helper()
				if readErr == nil {
					t.Fatalf("%s over %s in a lower segment returned no error", reader, kind)
				}
				var damaged *WALDamagedError
				if !errors.As(readErr, &damaged) {
					t.Fatalf("%s error = %v (%T), want *WALDamagedError", reader, readErr, readErr)
				}
				if damaged.Segment != segmentFileName(1) || damaged.Path != segmentFilePath(fixture.dir, 1) {
					t.Errorf("%s error names %s (%s), want %s (%s)", reader, damaged.Segment, damaged.Path, segmentFileName(1), segmentFilePath(fixture.dir, 1))
				}
				if damaged.Offset != fixture.offset {
					t.Errorf("%s Offset = %d, want %d", reader, damaged.Offset, fixture.offset)
				}
				if damaged.LastGoodSeq != fixture.lastGoodSeq || damaged.LastGoodOffset != fixture.lastGoodOffset {
					t.Errorf("%s last good = sequence %d at offset %d, want sequence %d at offset %d",
						reader, damaged.LastGoodSeq, damaged.LastGoodOffset, fixture.lastGoodSeq, fixture.lastGoodOffset)
				}
				if !damaged.BelowNewest {
					t.Errorf("%s BelowNewest = false, want true", reader)
				}
				if damaged.LaterSegments != later {
					t.Errorf("%s LaterSegments = %d, want %d", reader, damaged.LaterSegments, later)
				}
				if damaged.ChainFloor != w.chainFloor {
					t.Errorf("%s ChainFloor = %d, want %d", reader, damaged.ChainFloor, w.chainFloor)
				}
				if damaged.DiscardBytes != discard {
					t.Errorf("%s DiscardBytes = %d, want %d", reader, damaged.DiscardBytes, discard)
				}
				if damaged.Whole != 0 || damaged.Undecided {
					t.Errorf("%s Whole = %d, Undecided = %v, want 0 and false for a reader refusal", reader, damaged.Whole, damaged.Undecided)
				}
				if !strings.Contains(damaged.Reason, fixture.wantReason) {
					t.Errorf("%s Reason = %q, want it to contain %q", reader, damaged.Reason, fixture.wantReason)
				}
				requireFoundByReader(t, damaged)
				command := fmt.Sprintf("hoarddb-server -repair-log %s:%d", segmentFileName(1), fixture.offset)
				if !strings.Contains(readErr.Error(), command) {
					t.Errorf("%s error %q lacks the repair command %q", reader, readErr, command)
				}
			}

			_, readErr := w.ReadFrom(1)
			check("ReadFrom", readErr)

			cursor, err := w.OpenCursor(1)
			if err != nil {
				t.Fatalf("OpenCursor(1): %v", err)
			}
			_, _, batchErr := w.ReadBatch(cursor, ^uint64(0), 1<<30)
			check("ReadBatch", batchErr)
		})
	}
}
