package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// openHeldLog opens a new log held in format 2 with written entries, waits for
// its spare when it preallocates, and releases the hold.
func openHeldLog(t *testing.T, dir string, keys WALKeySource, preallocate bool, written int) *WAL {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{Preallocate: preallocate, SegmentBytes: spareTestSegment, HoldFormat2: true})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	for i := range written {
		appendAs(t, w, i+1)
	}
	if preallocate {
		waitForReadySpare(t, w)
	}
	return w
}

// appendAs appends one small entry and requires it to be given sequence want.
func appendAs(t *testing.T, w *WAL, want int) {
	t.Helper()
	seq, err := w.Append("bucket", OpInsert, fmt.Appendf(nil, "key%03d", want), []byte("v"))
	if err != nil || seq != uint64(want) {
		t.Fatalf("Append = %d, %v; want sequence %d", seq, err, want)
	}
}

// requireActive requires the active segment to be index, with a checksummed
// header or without one.
func requireActive(t *testing.T, w *WAL, when string, index int, checked bool) {
	t.Helper()
	raw := contentOrFail(t, segmentFilePath(w.dir, w.activeIndex))
	if onDisk := segmentEntryStartOf(raw) == WALSegmentHeaderLen; w.activeIndex != index || onDisk != checked {
		t.Fatalf("%s: the active segment is %d (checksummed header %v), want %d (%v)", when, w.activeIndex, onDisk, index, checked)
	}
}

// TestWALAppendAfterTheHoldStartsACheckedSegment: once the cluster allows it,
// the next append goes to a new segment with a checksummed header, and the log
// reads back whole across the change and a restart. Break by waiting for the
// segment to fill: the newest segment then keeps the limits of format 2 for
// up to 64 MiB of writes.
func TestWALAppendAfterTheHoldStartsACheckedSegment(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		w := openHeldLog(t, dir, keys, preallocate, 3)
		requireActive(t, w, "while held", 1, false)
		w.ReleaseFormat2Hold()
		requireActive(t, w, "after the release and before an append", 1, false)
		appendAs(t, w, 4)
		requireActive(t, w, "after the next append", 2, true)
		appendAs(t, w, 5)
		requireActive(t, w, "after one more", 2, true)
		requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 5)
		requireCheckedFrom(t, dir, "after the change", 2)
		closeWAL(t, w)
		w = openWALOrFail(t, dir, keys)
		defer closeWAL(t, w)
		requireNextAppend(t, w, 6)
	})
}

// TestWALFailedMoveToACheckedSegmentRefusesNoWrite: the current segment has
// room, so a segment that cannot be prepared costs no write its answer: the
// entry goes to the current segment, nothing is reported as a refusal, and the
// log tries again no sooner than the retry interval. Break by caching the
// failure as rotate does, which refuses every write for 10 s.
func TestWALFailedMoveToACheckedSegmentRefusesNoWrite(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()
			w := openHeldLog(t, dir, mode.keys(t), false, 1)
			defer closeWAL(t, w)
			clock, full, tries := time.Now(), true, 0
			fsync := w.sys.fsync
			w.sys.now = func() time.Time { return clock }
			w.sys.fsync = func(f *os.File) error {
				if filepath.Base(f.Name()) != walSpareTmpName {
					return fsync(f)
				}
				tries++
				if full {
					return syscall.ENOSPC
				}
				return fsync(f)
			}
			w.ReleaseFormat2Hold()
			for want := 2; want <= 4; want++ {
				appendAs(t, w, want)
				if err := w.WriteRefusal(); err != nil {
					t.Fatalf("WriteRefusal after a failed move = %v, want none: the current segment has room", err)
				}
			}
			requireActive(t, w, "after a failed move", 1, false)
			if tries != 1 {
				t.Fatalf("three appends in one interval tried %d times, want 1", tries)
			}
			clock, full = clock.Add(walRotationRetryInterval), false
			appendAs(t, w, 5)
			if tries != 2 {
				t.Fatalf("after the interval the log has tried %d times, want 2", tries)
			}
			requireActive(t, w, "after the interval", 2, true)
			requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 5)
		})
	}
}

// TestWALMoveToACheckedSegmentNeverFillsASpare: a preallocating log moves only
// into a spare that is ready. With one that turns out unusable, or with none,
// the append goes to the current segment and fills nothing itself; the filler
// makes the next one. Break by preparing the segment as a full one's rotation
// does: the append then writes 64 MiB of zeros under the lock.
func TestWALMoveToACheckedSegmentNeverFillsASpare(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()
			w := openHeldLog(t, dir, mode.keys(t), true, 1)
			defer closeWAL(t, w)
			// The filler has its own table, so this counts the append's fills.
			var ownFills atomic.Int64
			w.sys.fallocate = func(*os.File, int64) error {
				ownFills.Add(1)
				return errors.New("an append filled a spare")
			}
			clock := time.Now()
			w.sys.now = func() time.Time { return clock }
			if err := os.WriteFile(filepath.Join(dir, walSpareReadyName), []byte("no spare"), 0o600); err != nil {
				t.Fatal(err)
			}
			w.ReleaseFormat2Hold()
			appendAs(t, w, 2)
			requireActive(t, w, "with an unusable spare", 1, false)
			if fills := ownFills.Load(); fills != 0 {
				t.Fatalf("the append over an unusable spare filled %d itself, want 0", fills)
			}
			waitForReadySpare(t, w)
			appendAs(t, w, 3)
			requireActive(t, w, "inside the interval", 1, false)
			clock = clock.Add(walRotationRetryInterval)

			w.setSpareIdle()
			appendAs(t, w, 4)
			requireActive(t, w, "with no spare ready", 1, false)
			w.spareMu.Lock()
			w.spareState = spareReady
			w.spareMu.Unlock()
			appendAs(t, w, 5)
			requireActive(t, w, "with the filler's spare", 2, true)
			if fills := ownFills.Load(); fills != 0 {
				t.Fatalf("the appends filled %d spares themselves, want 0", fills)
			}
			requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 5)
		})
	}
}

// TestWALMoveToACheckedSegmentPoisonsAfterThePreparation: from the flush of
// the retired segment on, a failure means what it means in every rotation: the
// log refuses writes until a restart, which finds every acknowledged entry.
// Break by treating it as a failed preparation and writing on.
func TestWALMoveToACheckedSegmentPoisonsAfterThePreparation(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		w := openHeldLog(t, dir, keys, preallocate, 3)
		w.sys.syncDir = func(string) error { return syscall.EIO }
		w.ReleaseFormat2Hold()
		if seq, err := w.Append("bucket", OpInsert, []byte("lost"), []byte("v")); err == nil {
			t.Fatalf("Append over a failed directory sync was acknowledged as sequence %d", seq)
		}
		if err := w.WriteRefusal(); err == nil {
			t.Fatal("the log accepts writes after a rotation failed past its preparation")
		}
		_ = w.Close() // A poisoned log reports its failure here too.
		w = openWALOrFail(t, dir, keys)
		defer closeWAL(t, w)
		requireNextAppend(t, w, 4)
	})
}
