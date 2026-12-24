package storage

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// keepFromView builds a retention view of four segments starting at sequences 1, 4, 7 and 10, each
// 100 bytes, with the given modification times (offsets from base) and a 100-byte spare.
func keepFromView(base time.Time, modOffsets [4]time.Duration) WALRetention {
	view := WALRetention{SpareBytes: 100}
	for i, offset := range modOffsets {
		view.segments = append(view.segments, retainedSegment{
			size: 100, start: uint64(3*i + 1), startKnown: true, modTime: base.Add(offset),
		})
	}
	return view
}

func TestKeepFromAgeAndBytes(t *testing.T) {
	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	cutoff := base
	old, fresh, future := -time.Hour, time.Minute, 24*time.Hour

	ageCases := []struct {
		name        string
		mods        [4]time.Duration
		wantKeep    uint64
		wantBounded bool
	}{
		{"two old segments go", [4]time.Duration{old, old, fresh, fresh}, 8, true},
		{"every segment older than the window does not bound", [4]time.Duration{old, old, old, old}, 0, false},
		{"every segment within the window removes nothing", [4]time.Duration{fresh, fresh, fresh, fresh}, 2, true},
		{"a segment dated in the future is kept", [4]time.Duration{old, old, future, fresh}, 8, true},
		{"a segment exactly at the cutoff is within the window", [4]time.Duration{old, 0, fresh, fresh}, 5, true},
	}
	for _, tc := range ageCases {
		t.Run("age/"+tc.name, func(t *testing.T) {
			gotKeep, gotBounded := keepFromView(base, tc.mods).KeepFromAge(cutoff)
			if gotBounded != tc.wantBounded || (tc.wantBounded && gotKeep != tc.wantKeep) {
				t.Errorf("KeepFromAge = (%d, %v), want (%d, %v)", gotKeep, gotBounded, tc.wantKeep, tc.wantBounded)
			}
		})
	}

	byteCases := []struct {
		name        string
		max         int64
		wantKeep    uint64
		wantBounded bool
	}{
		{"cap holds the last three segments and the spare", 450, 5, true},
		{"the spare counts in the sum", 350, 8, true},
		{"cap holds everything", 500, 2, true},
		{"cap below the newest segment and the spare does not bound", 150, 0, false},
	}
	for _, tc := range byteCases {
		t.Run("bytes/"+tc.name, func(t *testing.T) {
			gotKeep, gotBounded := keepFromView(base, [4]time.Duration{}).KeepFromBytes(tc.max)
			if gotBounded != tc.wantBounded || (tc.wantBounded && gotKeep != tc.wantKeep) {
				t.Errorf("KeepFromBytes(%d) = (%d, %v), want (%d, %v)", tc.max, gotKeep, gotBounded, tc.wantKeep, tc.wantBounded)
			}
		})
	}

	t.Run("a kept segment with no known start does not bound", func(t *testing.T) {
		view := keepFromView(base, [4]time.Duration{old, old, fresh, fresh})
		view.segments[2].startKnown = false
		if _, bounded := view.KeepFromAge(cutoff); bounded {
			t.Errorf("KeepFromAge bounded on a kept segment whose start is unknown")
		}
		if _, bounded := view.KeepFromBytes(350); bounded {
			t.Errorf("KeepFromBytes bounded on a kept segment whose start is unknown")
		}
	})
}

// TestTheRetentionViewReadsEachSegmentsModificationTime proves the view carries the time the age bound
// uses, and that an empty segment inherits the start of the next one that holds an entry.
func TestTheRetentionViewReadsEachSegmentsModificationTime(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{3, 0, 3, 3})
	defer func() { _ = w.Close() }()
	segmentNames := w.listSegments()
	cutoff := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i, seg := range segmentNames {
		age := cutoff.Add(-time.Minute)
		if i >= 2 {
			age = cutoff.Add(time.Minute)
		}
		if err := os.Chtimes(filepath.Join(w.dir, seg.name), age, age); err != nil {
			t.Fatalf("dating segment %s: %v", seg.name, err)
		}
	}
	view, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView: %v", err)
	}
	keepFrom, bounded := view.KeepFromAge(cutoff)
	if !bounded || keepFrom != view.segments[2].start+1 {
		t.Fatalf("KeepFromAge = (%d, %v), want (%d, true)", keepFrom, bounded, view.segments[2].start+1)
	}
	for {
		removed, _, err := w.RemoveOldestSynced(keepFrom)
		if err != nil {
			t.Fatalf("RemoveOldestSynced: %v", err)
		}
		if !removed {
			break
		}
	}
	after, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView after the removals: %v", err)
	}
	if after.Segments != 2 || after.FirstSequence != view.segments[2].start {
		t.Errorf("after the removals the log holds %d segments from %d, want 2 from %d", after.Segments, after.FirstSequence, view.segments[2].start)
	}
}

func TestKeepFromBytesLeavesTheLogAtOrUnderTheCap(t *testing.T) {
	w := openRotatingLog(t, 8)
	view, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView: %v", err)
	}
	var tail int64
	for _, seg := range view.segments[len(view.segments)-3:] {
		tail += seg.size
	}
	capBytes := tail + view.SpareBytes
	keepFrom, bounded := view.KeepFromBytes(capBytes)
	if !bounded {
		t.Fatalf("KeepFromBytes(%d) did not bound a log of %d bytes", capBytes, view.Bytes)
	}
	for {
		removed, _, err := w.RemoveOldestSynced(keepFrom)
		if err != nil {
			t.Fatalf("RemoveOldestSynced: %v", err)
		}
		if !removed {
			break
		}
	}
	after, err := w.RetentionView()
	if err != nil {
		t.Fatalf("RetentionView after the removals: %v", err)
	}
	if after.Bytes > capBytes {
		t.Errorf("the log holds %d bytes after the pass, over the cap of %d", after.Bytes, capBytes)
	}
	if after.Segments != 3 {
		t.Errorf("the log holds %d segments after the pass, want the last 3", after.Segments)
	}
}

func TestRemovalFailedReportsTheStickyError(t *testing.T) {
	errUnlink := errors.New("injected unlink failure")
	var failing atomic.Bool
	restore := WrapWALRemovalForTest(func(op, path string, call func() error) error {
		if op == "remove" && failing.Load() {
			return errUnlink
		}
		return call()
	})
	w := openRotatingLog(t, 6)
	restore()
	failing.Store(true)
	if err := w.RemovalFailed(); err != nil {
		t.Fatalf("RemovalFailed before any removal = %v, want nil", err)
	}
	if _, _, err := w.RemoveOldestSynced(5); !errors.Is(err, errUnlink) {
		t.Fatalf("RemoveOldestSynced = %v, want the injected failure", err)
	}
	if err := w.RemovalFailed(); !errors.Is(err, errUnlink) {
		t.Errorf("RemovalFailed after a failed unlink = %v, want the injected failure", err)
	}
}
