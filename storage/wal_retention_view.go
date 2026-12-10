package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// WALRetention is a read-only picture of what the log holds on disk (BUG-0829 cut C1). Every
// figure is node-wide: the log is one per node, never per bucket.
type WALRetention struct {
	// Segments is the number of segment files; Bytes is their size on disk plus the spare's.
	Segments   int
	Bytes      int64
	SpareBytes int64
	// FirstSequence is the first retained sequence, LastSequence()+1 when the log holds none.
	FirstSequence uint64
	// OldestModTime and NewestModTime are the modification times of the oldest and the newest
	// segment file, zero when there is none.
	OldestModTime, NewestModTime time.Time

	segments []retainedSegment
}

// retainedSegment is one segment file as Truncate judges it: the sequence it starts at, which
// an empty segment takes from the next one that holds an entry.
type retainedSegment struct {
	size       int64
	start      uint64
	startKnown bool
}

// RetentionView reads the log's segments and reports what they hold. It removes and rewrites
// nothing, and it holds w.mu only to read the active segment's index and write offset; the
// listing, the stats and the first-entry reads run with no lock, as a reader's do. A segment that disappears
// between the listing and its read is skipped, so a concurrent Truncate cannot fail the view.
func (w *WAL) RetentionView() (WALRetention, error) {
	// The active segment's limit is read first, under mu and for no longer than that read; the
	// listing then runs with no lock, and returns its error where listSegments would return no
	// segments, because an unreadable directory must not read as an empty log.
	w.mu.Lock()
	activeIndex, activeLimit := w.activeIndex, w.entryLimitLocked(w.activeIndex)
	w.mu.Unlock()
	snapshot := readSnapshot{activeIndex: activeIndex, activeLimit: activeLimit}
	var err error
	if snapshot.segments, err = w.listSegmentsChecked(); err != nil {
		return WALRetention{}, err
	}
	view := WALRetention{segments: make([]retainedSegment, 0, len(snapshot.segments))}
	for _, seg := range snapshot.segments {
		info, err := os.Stat(filepath.Join(w.dir, seg.name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return WALRetention{}, fmt.Errorf("reading the size of WAL segment %s: %w", seg.name, err)
		}
		start, found, err := w.firstSequenceOf(seg, snapshot.limitFor(seg.index))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return WALRetention{}, fmt.Errorf("reading the first sequence of WAL segment %s for the retention view: %w", seg.name, err)
		}
		view.segments = append(view.segments, retainedSegment{size: info.Size(), start: start, startKnown: found})
		view.Bytes += info.Size()
		if view.OldestModTime.IsZero() || info.ModTime().Before(view.OldestModTime) {
			view.OldestModTime = info.ModTime()
		}
		if info.ModTime().After(view.NewestModTime) {
			view.NewestModTime = info.ModTime()
		}
	}
	view.Segments = len(view.segments)
	view.inheritEmptyStarts()
	view.FirstSequence = w.LastSequence() + 1
	for _, seg := range view.segments {
		if seg.startKnown {
			view.FirstSequence = seg.start
			break
		}
	}
	for _, spare := range []string{walSpareReadyName, walSpareTmpName} {
		info, err := os.Stat(filepath.Join(w.dir, spare))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return WALRetention{}, fmt.Errorf("reading the size of the WAL spare %s: %w", spare, err)
		}
		view.SpareBytes += info.Size()
	}
	view.Bytes += view.SpareBytes
	return view, nil
}

// listSegmentsChecked is listSegments that says why it found nothing: SegmentBytes refuses an
// unreadable directory the same way.
func (w *WAL) listSegmentsChecked() ([]segmentRef, error) {
	dirEntries, err := os.ReadDir(w.dir)
	if err != nil {
		return nil, fmt.Errorf("listing the WAL directory %s: %w", w.dir, err)
	}
	var segments []segmentRef
	for _, e := range dirEntries {
		if e.IsDir() || !isWALSegmentFile(e.Name()) {
			continue
		}
		idx, err := parseWALSegmentIndex(e.Name())
		if err != nil {
			continue
		}
		segments = append(segments, segmentRef{name: e.Name(), index: idx})
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].index < segments[j].index })
	return segments, nil
}

// inheritEmptyStarts gives a segment that holds no entry the start of the next one that does,
// the rule Truncate applies (BUG-0180): an empty segment covers no sequence, so it goes with
// everything behind it and never makes the segment in front of it look removable. An empty
// segment with no entry after it stays unknown, which Truncate treats as above every bound.
func (v *WALRetention) inheritEmptyStarts() {
	for i := len(v.segments) - 2; i >= 0; i-- {
		if !v.segments[i].startKnown {
			v.segments[i].start, v.segments[i].startKnown = v.segments[i+1].start, v.segments[i+1].startKnown
		}
	}
}

// RemovableThrough reports the segments, and their bytes, that Truncate(upToSeq) would remove
// from the log this view was read from. It is the same walk as Truncate's removal loop, over
// the starts the view already holds: a segment goes when its successor starts at or below
// upToSeq, so the segment holding upToSeq itself and the last segment stay.
func (v WALRetention) RemovableThrough(upToSeq uint64) (segments int, bytes int64) {
	for i, seg := range v.segments {
		if i+1 >= len(v.segments) || !v.segments[i+1].startKnown || v.segments[i+1].start > upToSeq {
			break
		}
		segments++
		bytes += seg.size
	}
	return segments, bytes
}
