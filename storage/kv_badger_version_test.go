package storage

import (
	"encoding/binary"
	"sync"
	"testing"
)

// TestBadgerKVCommitVersionCountsBatches pins the reader the dump snapshot's write budget counts
// with (online dump spec 7.4): every committed batch moves CommitVersion by one, whatever it holds,
// and a read moves it by nothing.
func TestBadgerKVCommitVersionCountsBatches(t *testing.T) {
	kv, err := OpenBadgerKV(t.TempDir(), BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	})
	var reporter VersionReporter = kv

	before := reporter.CommitVersion()
	const batches = 1000
	key := make([]byte, 8)
	for i := range batches {
		batch := kv.NewBatch()
		binary.BigEndian.PutUint64(key, uint64(i))
		if err := batch.Set(key, []byte("first")); err != nil {
			t.Fatalf("batch %d: Set: %v", i, err)
		}
		if err := batch.Set(append([]byte("second-"), key...), []byte("second")); err != nil {
			t.Fatalf("batch %d: Set: %v", i, err)
		}
		if err := batch.Commit(false); err != nil {
			t.Fatalf("batch %d: Commit: %v", i, err)
		}
	}
	afterWrites := reporter.CommitVersion()
	if moved := afterWrites - before; moved != batches {
		t.Fatalf("%d committed batches moved CommitVersion by %d, want exactly %d", batches, moved, batches)
	}

	snapshot := kv.NewSnapshot()
	if _, err := snapshot.Get(key); err != nil {
		t.Fatalf("reading a committed key: %v", err)
	}
	iterator := snapshot.NewIterator(IterOptions{})
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
	}
	iterator.Close()
	snapshot.Discard()
	if moved := reporter.CommitVersion() - afterWrites; moved != 0 {
		t.Fatalf("a snapshot read moved CommitVersion by %d, want 0", moved)
	}
}

// TestBadgerKVCommitVersionReadsAfterClose pins that a closed store still answers with its count:
// the reading never touches Badger, so the reaper of a stopping node reads no released instance.
func TestBadgerKVCommitVersionReadsAfterClose(t *testing.T) {
	kv, err := OpenBadgerKV(t.TempDir(), BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	batch := kv.NewBatch()
	if err := batch.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := batch.Commit(false); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := kv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if version := kv.CommitVersion(); version != 1 {
		t.Fatalf("CommitVersion on a closed store after one batch = %d, want 1", version)
	}
}

// TestBadgerKVCommitVersionUnderConcurrentCommits pins that CommitVersion is safe to read while
// other goroutines commit, which the dump snapshot's reaper does every tick on a live node: under
// -race a reader of Badger's memtable version races its write goroutine. It also pins the count:
// every batch that wrote a key moves the version by one, and an empty batch moves it by nothing.
func TestBadgerKVCommitVersionUnderConcurrentCommits(t *testing.T) {
	kv, err := OpenBadgerKV(t.TempDir(), BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	})
	before := kv.CommitVersion()
	const committers, batchesEach = 4, 300
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				kv.CommitVersion()
			}
		}
	}()
	var wg sync.WaitGroup
	for c := range committers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := make([]byte, 9)
			key[0] = byte(c)
			for i := range batchesEach {
				binary.BigEndian.PutUint64(key[1:], uint64(i))
				batch := kv.NewBatch()
				if err := batch.Set(key, []byte("v")); err != nil {
					t.Errorf("committer %d batch %d: Set: %v", c, i, err)
					return
				}
				if err := batch.Commit(false); err != nil {
					t.Errorf("committer %d batch %d: Commit: %v", c, i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-readerDone
	if err := kv.NewBatch().Commit(false); err != nil {
		t.Fatalf("committing an empty batch: %v", err)
	}
	if moved := kv.CommitVersion() - before; moved != committers*batchesEach {
		t.Fatalf("%d batches that wrote a key and one empty batch moved CommitVersion by %d, want %d",
			committers*batchesEach, moved, committers*batchesEach)
	}
}
