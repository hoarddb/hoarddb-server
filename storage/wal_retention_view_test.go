package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// openRotatingLog opens a log whose every entry rotates into a segment of its own, and
// appends entries to it.
func openRotatingLog(t *testing.T, entries int) *WAL {
	t.Helper()
	w, err := OpenWAL(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("opening the log: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	w.maxFileSize = 150
	payload := bytes.Repeat([]byte("x"), 64)
	for i := 0; i < entries; i++ {
		if _, err := w.Append("b", OpInsert, []byte(fmt.Sprintf("k%d", i)), payload); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	return w
}

func TestRetentionViewReportsFirstSequenceSizeAndAge(t *testing.T) {
	w := openRotatingLog(t, 8)
	segmentNames := w.listSegments()
	oldest := time.Now().Add(-3 * time.Hour).Truncate(time.Second)
	if err := os.Chtimes(filepath.Join(w.dir, segmentNames[0].name), oldest, oldest); err != nil {
		t.Fatalf("aging the oldest segment: %v", err)
	}

	view, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView: %v", err)
	}
	wantBytes, err := w.SegmentBytes()
	if err != nil {
		t.Fatalf("SegmentBytes: %v", err)
	}
	if view.Segments != len(segmentNames) || view.Bytes != wantBytes {
		t.Errorf("view holds %d segments and %d bytes, want %d and %d", view.Segments, view.Bytes, len(segmentNames), wantBytes)
	}
	if view.FirstSequence != 1 {
		t.Errorf("FirstSequence = %d, want 1", view.FirstSequence)
	}
	if !view.OldestModTime.Equal(oldest) {
		t.Errorf("OldestModTime = %v, want %v", view.OldestModTime, oldest)
	}
	if !view.NewestModTime.After(view.OldestModTime) {
		t.Errorf("NewestModTime %v is not after OldestModTime %v", view.NewestModTime, view.OldestModTime)
	}

	if err := w.Truncate(4); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	view, err = w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView after truncation: %v", err)
	}
	if view.FirstSequence != 4 {
		t.Errorf("FirstSequence after Truncate(4) = %d, want 4", view.FirstSequence)
	}
}

func TestRetentionViewOfAnEmptyLogHoldsNothingRemovable(t *testing.T) {
	w := openRotatingLog(t, 0)
	view, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView: %v", err)
	}
	if view.FirstSequence != 1 {
		t.Errorf("FirstSequence of an empty log = %d, want 1", view.FirstSequence)
	}
	if segments, bytes := view.RemovableThrough(1 << 40); segments != 0 || bytes != 0 {
		t.Errorf("an empty log has %d removable segments and %d bytes, want none", segments, bytes)
	}
}

// TestRemovableThroughMatchesWhatTruncateRemoves ties the report to the deleter: the figure an
// operator reads is the figure Truncate would act on, bound by bound.
func TestRemovableThroughMatchesWhatTruncateRemoves(t *testing.T) {
	w := openRotatingLog(t, 8)
	for upTo := uint64(0); upTo <= 10; upTo++ {
		view, err := w.RetentionView()
		if err != nil {
			t.Fatalf("RetentionView before Truncate(%d): %v", upTo, err)
		}
		if view.Segments == 0 {
			t.Fatalf("the view before Truncate(%d) holds no segment, so it proves nothing", upTo)
		}
		wantSegments, wantBytes := view.RemovableThrough(upTo)
		before := view.Bytes - view.SpareBytes
		if err := w.Truncate(upTo); err != nil {
			t.Fatalf("Truncate(%d): %v", upTo, err)
		}
		after, err := w.RetentionView()
		if err != nil {
			t.Fatalf("RetentionView after Truncate(%d): %v", upTo, err)
		}
		if gotSegments := view.Segments - after.Segments; gotSegments != wantSegments {
			t.Errorf("Truncate(%d) removed %d segments, the view said %d", upTo, gotSegments, wantSegments)
		}
		if gotBytes := before - (after.Bytes - after.SpareBytes); gotBytes != wantBytes {
			t.Errorf("Truncate(%d) freed %d bytes, the view said %d", upTo, gotBytes, wantBytes)
		}
	}
}

// TestRemovableThroughAgreesWithTruncateOverEmptySegments covers the layouts BUG-0180 is about: an empty
// segment in the middle (a successor that starts where the next entry does) and empty ones at the
// end (a crash after rotation). Bytes are compared without the spare, which a filler may change
// between two reads.
func TestRemovableThroughAgreesWithTruncateOverEmptySegments(t *testing.T) {
	for _, layout := range [][]int{{3, 0, 3, 3}, {3, 3, 3, 0}, {3, 3, 0, 0}, {3, 0, 0, 3}} {
		for upTo := uint64(0); upTo <= 12; upTo++ {
			t.Run(fmt.Sprintf("%v through %d", layout, upTo), func(t *testing.T) {
				w := openSegmentedWAL(t, nil, layout)
				defer func() { _ = w.Close() }()
				view, err := w.RetentionView()
				if err != nil {
					t.Fatalf("RetentionView: %v", err)
				}
				wantSegments, wantBytes := view.RemovableThrough(upTo)
				if err := w.Truncate(upTo); err != nil {
					t.Fatalf("Truncate(%d): %v", upTo, err)
				}
				after, err := w.RetentionView()
				if err != nil {
					t.Fatalf("RetentionView after Truncate: %v", err)
				}
				if got := view.Segments - after.Segments; got != wantSegments {
					t.Errorf("Truncate removed %d segments, the view said %d", got, wantSegments)
				}
				if got := (view.Bytes - view.SpareBytes) - (after.Bytes - after.SpareBytes); got != wantBytes {
					t.Errorf("Truncate freed %d bytes, the view said %d", got, wantBytes)
				}
			})
		}
	}
}

func TestTheRetentionViewChangesNothingOnDisk(t *testing.T) {
	w := openRotatingLog(t, 8)
	listing := func() string {
		dirEntries, err := os.ReadDir(w.dir)
		if err != nil {
			t.Fatalf("reading the log directory: %v", err)
		}
		var out string
		for _, e := range dirEntries {
			info, err := e.Info()
			if err != nil {
				t.Fatalf("stat %s: %v", e.Name(), err)
			}
			out += fmt.Sprintf("%s %d %d\n", e.Name(), info.Size(), info.ModTime().UnixNano())
		}
		return out
	}
	before := listing()
	view, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView: %v", err)
	}
	view.RemovableThrough(1 << 40)
	if after := listing(); after != before {
		t.Errorf("the log directory changed:\nbefore:\n%safter:\n%s", before, after)
	}
}

// TestRetentionViewOfAnUnreadableLogDirectoryIsAnError: a directory that cannot be listed must not
// read as a log of 0 bytes, which is what a gauge would then export. SegmentBytes refuses the same
// directory, and the view must agree with it.
func TestRetentionViewOfAnUnreadableLogDirectoryIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any directory")
	}
	w := openRotatingLog(t, 4)
	if err := os.Chmod(w.dir, 0o300); err != nil {
		t.Fatalf("making the log directory unreadable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(w.dir, 0o700) })
	if _, err := w.SegmentBytes(); err == nil {
		t.Fatal("SCENARIO NOT REACHED: SegmentBytes read the directory")
	}
	if view, err := w.RetentionView(); err == nil {
		t.Errorf("RetentionView of an unreadable directory returned %d segments, %d bytes and no error", view.Segments, view.Bytes)
	}
}

func TestRetentionViewOfAMissingLogDirectoryIsAnError(t *testing.T) {
	w := openRotatingLog(t, 4)
	if err := os.RemoveAll(w.dir); err != nil {
		t.Fatalf("removing the log directory: %v", err)
	}
	if view, err := w.RetentionView(); err == nil {
		t.Errorf("RetentionView of a missing directory returned %d segments, %d bytes and no error", view.Segments, view.Bytes)
	}
}
