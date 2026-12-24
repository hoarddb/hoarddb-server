package storage

import (
	"bytes"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestWALRotateRefusesAfterAFlushFailedWhileItWaited: an append that needs a
// rotation waits for the group-commit flush still running on the outgoing
// segment. When that flush fails, the log is failed, and the rotation must not
// go on to close the segment, name the next one and write the waiting entry
// there: its own flush of the same file can return nil (Linux reports a flush
// error once), so the failure would be followed by durable changes, and an
// entry the failed flush lost would sit below the newest segment. Break by
// removing the failed-log check after the rotation's wait: wal_00002.log is
// then named and holds sequence 2.
func TestWALRotateRefusesAfterAFlushFailedWhileItWaited(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWALWithOptions(dir, nil, WALOptions{SegmentBytes: 4096})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	entered := make(chan struct{})
	release := make(chan struct{})
	var flushes atomic.Int32
	realFlush := w.sys.flush
	w.sys.flush = func(file *os.File) error {
		if flushes.Add(1) == 1 {
			close(entered)
			<-release
			return errors.New("injected flush failure")
		}
		return realFlush(file)
	}

	var wg sync.WaitGroup
	var errSmall, errLarge error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, errSmall = w.Append("bucket", OpInsert, []byte("small"), []byte("v"))
	}()
	<-entered

	wg.Add(1)
	go func() {
		defer wg.Done()
		_, errLarge = w.Append("bucket", OpInsert, []byte("large"), bytes.Repeat([]byte{'x'}, 4000))
	}()
	// The large append holds mu from the moment it enters writeLocked; it
	// then needs a rotation and waits there for the small append's flush.
	deadline := time.Now().Add(10 * time.Second)
	for w.mu.TryLock() {
		w.mu.Unlock()
		if time.Now().After(deadline) {
			close(release)
			wg.Wait()
			t.Fatal("the large append never took the log's lock")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if errSmall == nil {
		t.Error("the append whose flush failed was acknowledged")
	}
	if errLarge == nil {
		t.Error("the append that waited on the failed flush was acknowledged")
	}
	if got := w.LastSequence(); got > 1 {
		t.Errorf("LastSequence = %d after the failed flush, want at most 1: the waiting append drew a sequence", got)
	}
	if _, statErr := os.Stat(segmentFilePath(dir, 2)); statErr == nil {
		t.Errorf("the rotation named %s after the log failed", segmentFileName(2))
	} else if !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("stat %s: %v", segmentFileName(2), statErr)
	}
	if got := flushes.Load(); got != 1 {
		t.Errorf("the log flushed %d times, want 1: nothing may be flushed after the failure", got)
	}
}
