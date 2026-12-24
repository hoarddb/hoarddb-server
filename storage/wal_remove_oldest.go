package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

// FirstSequenceChecked is FirstSequence that returns an error when the log's
// directory cannot be listed, where FirstSequence reads it as an empty log
// (LastSequence()+1, nil). A caller that clamps a scan to the first sequence
// must use this one: an unreadable directory would otherwise start the scan past
// every record.
func (w *WAL) FirstSequenceChecked() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	segments, err := w.listSegmentsChecked()
	if err != nil {
		return 0, err
	}
	for _, seg := range segments {
		seq, found, err := w.firstSequenceOf(seg, w.entryLimitLocked(seg.index))
		if err != nil {
			return 0, err
		}
		if found {
			return seq, nil
		}
	}
	return w.lastSeq + 1, nil
}

// RemoveOldestSynced removes the log's oldest segment when its successor's first
// sequence is at or below keepFrom-1, so no entry at or above keepFrom is removed
// and a segment whose successor starts at keepFrom is kept. It syncs the directory
// before it returns. It never removes the last non-empty segment. After a failed
// removal or sync every later call returns that error and removes nothing.
//
// The removal and the sync go through the walSyscalls table, so a test can record
// their order or fail either. WAL.Truncate removes with os.Remove and is not used
// here.
func (w *WAL) RemoveOldestSynced(keepFrom uint64) (removed bool, freed int64, err error) {
	w.mu.Lock()
	if w.removeErr != nil {
		err = w.removeErr
		w.mu.Unlock()
		return false, 0, err
	}
	oldest, found, err := w.oldestRemovableLocked(keepFrom)
	if err != nil || !found {
		w.mu.Unlock()
		return false, 0, err
	}
	path := filepath.Join(w.dir, oldest.name)
	info, err := os.Stat(path)
	if err != nil {
		w.mu.Unlock()
		return false, 0, fmt.Errorf("reading the size of WAL segment %s before removing it: %w", oldest.name, err)
	}
	if err := w.sys.remove(path); err != nil {
		w.removeErr = fmt.Errorf("removing WAL segment %s: %w", oldest.name, err)
		err = w.removeErr
		w.mu.Unlock()
		return false, 0, err
	}
	w.mu.Unlock()

	// The sync runs without mu so appends are not held across a disk flush.
	if err := w.sys.syncDir(w.dir); err != nil {
		err = fmt.Errorf("syncing the WAL directory %s after removing segment %s: %w", w.dir, oldest.name, err)
		w.mu.Lock()
		if w.removeErr == nil {
			w.removeErr = err
		}
		w.mu.Unlock()
		return true, info.Size(), err
	}
	return true, info.Size(), nil
}

// oldestRemovableLocked returns the oldest segment when RemoveOldestSynced may
// remove it. An empty segment starts where the next non-empty one does (the rule
// of Truncate, BUG-0180), so the walk stops at the first segment after the oldest
// that holds an entry; empty segments at the end have no such successor and keep
// everything in front of them.
func (w *WAL) oldestRemovableLocked(keepFrom uint64) (segmentRef, bool, error) {
	if keepFrom == 0 {
		return segmentRef{}, false, nil
	}
	segments, err := w.listSegmentsChecked()
	if err != nil {
		return segmentRef{}, false, err
	}
	for _, successor := range segments[min(1, len(segments)):] {
		start, found, err := w.firstSequenceOf(successor, w.entryLimitLocked(successor.index))
		if err != nil {
			return segmentRef{}, false, fmt.Errorf("reading the first sequence of WAL segment %s for removal: %w", successor.name, err)
		}
		if found {
			return segments[0], start <= keepFrom-1, nil
		}
	}
	return segmentRef{}, false, nil
}

// RemovalFailed returns the sticky error of a failed RemoveOldestSynced removal or directory sync, nil
// while none has failed. It reads only, so a caller can stop before a sample, a walk and a store sync that
// every later removal would refuse anyway.
func (w *WAL) RemovalFailed() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.removeErr
}
