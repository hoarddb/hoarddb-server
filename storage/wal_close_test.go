package storage

import (
	"errors"
	"testing"
)

// TestACleanLogCloseCoversEveryWrittenSequence: Close fsyncs the active file, so every sequence
// written is durable and SyncedSequence says so. Buffered durability relies on it: the store's
// closing flush runs its log barrier after the log closed, and a barrier that found
// high > SyncedSequence would fail on a closed log and leave every clean stop with unflushed
// memtables (reconciler finding N1).
func TestACleanLogCloseCoversEveryWrittenSequence(t *testing.T) {
	wal := openWALOrFail(t, t.TempDir(), nil)
	var last uint64
	for range 5 {
		cursor, err := wal.AppendUnsyncedFrom("", OpInsert, []byte("key"), []byte("value"), WALOrigin{Kind: WALOriginOwn, Epoch: 1})
		if err != nil {
			t.Fatalf("appending without a sync: %v", err)
		}
		last = cursor
	}
	if got := wal.SyncedSequence(); got >= last {
		t.Fatalf("SCENARIO NOT REACHED: the log already synced %d of %d before Close", got, last)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, want := wal.SyncedSequence(), wal.LastSequence(); got != want {
		t.Fatalf("after a clean Close SyncedSequence() = %d, want LastSequence() = %d: Close fsynced the file but left the synced sequence behind", got, want)
	}
}

// TestAPoisonedLogCloseAdvancesNoSyncedSequence: after a failed fsync a later successful one proves
// nothing about the entries the failed one covered, so Close of a poisoned log leaves the synced
// sequence where it was and a barrier through those entries still fails.
func TestAPoisonedLogCloseAdvancesNoSyncedSequence(t *testing.T) {
	wal := openWALOrFail(t, t.TempDir(), nil)
	cursor, err := wal.AppendUnsyncedFrom("", OpInsert, []byte("key"), []byte("value"), WALOrigin{Kind: WALOriginOwn, Epoch: 1})
	if err != nil {
		t.Fatalf("appending without a sync: %v", err)
	}
	wal.syncMu.Lock()
	wal.syncErr = errors.New("simulated fsync failure")
	wal.syncMu.Unlock()
	_ = wal.Close()
	if got := wal.SyncedSequence(); got >= cursor {
		t.Fatalf("a poisoned log's Close advanced SyncedSequence to %d, past the unconfirmed entry %d", got, cursor)
	}
}
