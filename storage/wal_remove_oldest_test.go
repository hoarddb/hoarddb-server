package storage

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func segmentNames(w *WAL) []string {
	var names []string
	for _, seg := range w.listSegments() {
		names = append(names, seg.name)
	}
	return names
}

// TestRemoveOldestSyncedRemovesOneSegmentAndKeepsTheBound is T-W1: segments start at 1, 4 and 7.
func TestRemoveOldestSyncedRemovesOneSegmentAndKeepsTheBound(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{3, 3, 3})
	defer func() { _ = w.Close() }()
	before := segmentNames(w)

	removed, freed, err := w.RemoveOldestSynced(4)
	if err != nil || removed || freed != 0 {
		t.Fatalf("RemoveOldestSynced(4) = %v, %d, %v; the successor starts at 4, so the segment must stay", removed, freed, err)
	}
	if !reflect.DeepEqual(segmentNames(w), before) {
		t.Fatalf("segments changed on a kept bound: %v, was %v", segmentNames(w), before)
	}

	info, err := os.Stat(w.dir + "/" + before[0])
	if err != nil {
		t.Fatalf("stat oldest segment: %v", err)
	}
	removed, freed, err = w.RemoveOldestSynced(5)
	if err != nil || !removed || freed != info.Size() {
		t.Fatalf("RemoveOldestSynced(5) = %v, %d, %v; want true, %d, nil", removed, freed, err, info.Size())
	}
	if !reflect.DeepEqual(segmentNames(w), before[1:]) {
		t.Fatalf("segments = %v, want %v", segmentNames(w), before[1:])
	}
	if first, err := w.FirstSequenceChecked(); err != nil || first != 4 {
		t.Fatalf("FirstSequenceChecked = %d, %v; want 4, nil", first, err)
	}

	removed, _, err = w.RemoveOldestSynced(5)
	if err != nil || removed {
		t.Fatalf("second RemoveOldestSynced(5) = %v, %v; the next successor starts at 7", removed, err)
	}
	// Whatever the bound, the last segment stays.
	for range before {
		if _, _, err := w.RemoveOldestSynced(1 << 40); err != nil {
			t.Fatalf("RemoveOldestSynced(1<<40): %v", err)
		}
	}
	if got := segmentNames(w); !reflect.DeepEqual(got, before[2:]) {
		t.Fatalf("segments = %v, want only the last %v", got, before[2:])
	}
}

// TestEachRemovalIsSyncedBeforeItReturns is T-W2.
func TestEachRemovalIsSyncedBeforeItReturns(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{2, 2, 2, 2})
	defer func() { _ = w.Close() }()
	var recorder walSyscallRecorder
	recorder.attach(w)

	for call := 0; call < 3; call++ {
		mark := len(recorder.seen())
		removed, _, err := w.RemoveOldestSynced(1 << 40)
		if err != nil || !removed {
			t.Fatalf("call %d: removed=%v err=%v", call, removed, err)
		}
		var order []string
		for _, event := range recorder.seen()[mark:] {
			if call, _, _ := strings.Cut(event, " "); call == "remove" || call == "syncDir" {
				order = append(order, call)
			}
		}
		if want := []string{"remove", "syncDir"}; !reflect.DeepEqual(order, want) {
			t.Fatalf("call %d recorded %v, want remove then syncDir before the return", call, recorder.seen()[mark:])
		}
	}
}

// TestRemoveOldestSyncedAgreesWithTruncateOverEmptySegments is T-W3.
func TestRemoveOldestSyncedAgreesWithTruncateOverEmptySegments(t *testing.T) {
	for _, layout := range [][]int{{3, 0, 3, 3}, {3, 3, 3, 0}, {3, 3, 0, 0}, {3, 0, 0, 3}} {
		for upTo := uint64(0); upTo <= 12; upTo++ {
			viaTruncate := openSegmentedWAL(t, nil, layout)
			if err := viaTruncate.Truncate(upTo); err != nil {
				t.Fatalf("Truncate(%d): %v", upTo, err)
			}
			viaRemove := openSegmentedWAL(t, nil, layout)
			for {
				removed, _, err := viaRemove.RemoveOldestSynced(upTo + 1)
				if err != nil {
					t.Fatalf("layout %v bound %d: %v", layout, upTo, err)
				}
				if !removed {
					break
				}
			}
			if got, want := len(viaRemove.listSegments()), len(viaTruncate.listSegments()); got != want {
				t.Errorf("layout %v bound %d: RemoveOldestSynced left %d segments, Truncate left %d", layout, upTo, got, want)
			}
			gotFirst, _ := viaRemove.FirstSequenceChecked()
			wantFirst, _ := viaTruncate.FirstSequenceChecked()
			if gotFirst != wantFirst {
				t.Errorf("layout %v bound %d: First = %d, Truncate leaves %d", layout, upTo, gotFirst, wantFirst)
			}
			_ = viaTruncate.Close()
			_ = viaRemove.Close()
		}
	}
}

// TestAFailedDirectorySyncStopsEveryLaterRemoval is T-W4.
func TestAFailedDirectorySyncStopsEveryLaterRemoval(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{2, 2, 2, 2})
	defer func() { _ = w.Close() }()
	injected := errors.New("injected directory sync failure")
	w.sys.syncDir = func(string) error { return injected }

	if _, _, err := w.RemoveOldestSynced(1 << 40); !errors.Is(err, injected) {
		t.Fatalf("first call err = %v, want the injected sync error", err)
	}
	left := len(w.listSegments())
	removed, _, err := w.RemoveOldestSynced(1 << 40)
	if !errors.Is(err, injected) || removed {
		t.Fatalf("later call = %v, %v; want the sticky error and no removal", removed, err)
	}
	if got := len(w.listSegments()); got != left {
		t.Fatalf("a later call removed segments: %d left, was %d", got, left)
	}
}

// TestAReadDirErrorIsNotAnEmptyLog is T-B5.
func TestAReadDirErrorIsNotAnEmptyLog(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any directory")
	}
	w := openSegmentedWAL(t, nil, []int{2, 2, 2})
	defer func() { _ = w.Close() }()
	if first, err := w.FirstSequenceChecked(); err != nil || first != 1 {
		t.Fatalf("healthy FirstSequenceChecked = %d, %v; want 1, nil", first, err)
	}
	if err := os.Chmod(w.dir, 0o300); err != nil {
		t.Fatalf("making the log directory unreadable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(w.dir, 0o700) })
	if _, err := os.ReadDir(w.dir); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the directory is readable")
	}
	if first, err := w.FirstSequenceChecked(); err == nil {
		t.Errorf("FirstSequenceChecked of an unreadable directory = %d, nil; it read as an empty log", first)
	}
	if removed, _, err := w.RemoveOldestSynced(1 << 40); err == nil {
		t.Errorf("RemoveOldestSynced of an unreadable directory = %v, nil; want the listing error", removed)
	}
}

// TestFirstSequenceCheckedReadsAnEmptyLogAndNamesAMissingDirectory pins two gaps: a
// directory with no segment is an empty log (the next sequence, no error), and a
// directory that is gone is an error, not an empty log.
func TestFirstSequenceCheckedReadsAnEmptyLogAndNamesAMissingDirectory(t *testing.T) {
	empty, err := OpenWAL(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer func() { _ = empty.Close() }()
	segments, err := os.ReadDir(empty.dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, segment := range segments {
		if err := os.Remove(empty.dir + "/" + segment.Name()); err != nil {
			t.Fatal(err)
		}
	}
	if first, err := empty.FirstSequenceChecked(); err != nil || first != empty.LastSequence()+1 {
		t.Fatalf("FirstSequenceChecked of a directory with no segment = %d, %v; want %d, nil", first, err, empty.LastSequence()+1)
	}

	w := openSegmentedWAL(t, nil, []int{2, 2})
	defer func() { _ = w.Close() }()
	moved := w.dir + ".moved"
	if err := os.Rename(w.dir, moved); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(moved, w.dir) })
	if first, err := w.FirstSequenceChecked(); err == nil {
		t.Fatalf("FirstSequenceChecked of a missing directory = %d, nil; it read as an empty log", first)
	}
}

// TestAFailedRemovalSetsTheStickyErrorAndKeepsTheSegment: a failure of the removal itself returns
// (false, 0, err), and every later call returns the same error and removes nothing.
func TestAFailedRemovalSetsTheStickyErrorAndKeepsTheSegment(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{2, 2, 2})
	defer func() { _ = w.Close() }()
	injected := errors.New("injected removal failure")
	w.sys.remove = func(string) error { return injected }
	before := segmentNames(w)

	removed, freed, err := w.RemoveOldestSynced(1 << 40)
	if !errors.Is(err, injected) || removed || freed != 0 {
		t.Fatalf("RemoveOldestSynced = %v, %d, %v; want false, 0 and the injected error", removed, freed, err)
	}
	// The next call must fail on the sticky error even when the removal would now work.
	w.sys.remove = os.Remove
	removed, freed, err = w.RemoveOldestSynced(1 << 40)
	if !errors.Is(err, injected) || removed || freed != 0 {
		t.Fatalf("later RemoveOldestSynced = %v, %d, %v; want the sticky error and no removal", removed, freed, err)
	}
	if !reflect.DeepEqual(segmentNames(w), before) {
		t.Fatalf("segments = %v, want %v untouched", segmentNames(w), before)
	}
}

// TestRemoveOldestSyncedWithKeepFromZeroRemovesNothing: no bound means nothing may go.
func TestRemoveOldestSyncedWithKeepFromZeroRemovesNothing(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{2, 2, 2})
	defer func() { _ = w.Close() }()
	before := segmentNames(w)
	if removed, freed, err := w.RemoveOldestSynced(0); err != nil || removed || freed != 0 {
		t.Fatalf("RemoveOldestSynced(0) = %v, %d, %v; want false, 0, nil", removed, freed, err)
	}
	if !reflect.DeepEqual(segmentNames(w), before) {
		t.Fatalf("segments = %v, want %v untouched", segmentNames(w), before)
	}
}

// TestRemoveOldestSyncedRacesAnAppender runs removals while another goroutine appends; run it with
// -race. No appended entry may be lost and the log must stay readable from its first sequence.
func TestRemoveOldestSyncedRacesAnAppender(t *testing.T) {
	w := openSegmentedWAL(t, nil, []int{2, 2, 2, 2, 2, 2})
	defer func() { _ = w.Close() }()
	appended := make(chan error, 1)
	var last atomic.Uint64
	go func() {
		for i := 0; i < 200; i++ {
			seq, err := w.Append("b", OpInsert, []byte(fmt.Sprintf("race%d", i)), []byte("v"))
			if err != nil {
				appended <- err
				return
			}
			last.Store(seq)
			if i%20 == 19 {
				w.mu.Lock()
				err := w.rotate()
				w.mu.Unlock()
				if err != nil {
					appended <- err
					return
				}
			}
		}
		appended <- nil
	}()
	removals := 0
	for done := false; !done; {
		select {
		case err := <-appended:
			if err != nil {
				t.Fatalf("appender: %v", err)
			}
			done = true
		default:
			removed, _, err := w.RemoveOldestSynced(1 << 40)
			if err != nil {
				t.Fatalf("RemoveOldestSynced: %v", err)
			}
			if removed {
				removals++
			}
		}
	}
	if removals == 0 {
		t.Fatal("SCENARIO NOT REACHED: no segment was removed while the appender ran")
	}
	first, err := w.FirstSequenceChecked()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := w.LastSequence(), last.Load(); got != want {
		t.Fatalf("LastSequence = %d, want the appender's last %d", got, want)
	}
	assertRetained(t, w, first, w.LastSequence())
}
