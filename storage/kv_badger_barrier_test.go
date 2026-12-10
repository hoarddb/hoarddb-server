package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestAFailedLogBarrierPoisonsTheStoreSync: a store sync calls the node's log barrier after Badger's
// sync and before the sync marker advances. A barrier error is a failed sync: the store is poisoned
// (every later sync and commit refuses) and the marker file is byte for byte what it was.
func TestAFailedLogBarrierPoisonsTheStoreSync(t *testing.T) {
	kv, dir := openVouchedForTest(t)
	setDurably(t, kv, "before")
	marker := func() []byte {
		contents, err := os.ReadFile(filepath.Join(dir, vouchedFileName))
		noErr(t, err)
		return contents
	}
	before := marker()

	barrierErr := errors.New("the log could not be synced")
	calls := 0
	kv.SetLogBarrier(func() error {
		calls++
		return barrierErr
	})
	// The same barrier gates the closing flush, which would keep its memtable and fail Close.
	t.Cleanup(func() { kv.SetLogBarrier(nil) })
	setUnsynced(t, kv, "after")
	err := kv.Sync()
	isTrue(t, errors.Is(err, barrierErr), "a failed barrier did not fail the sync: %v", err)
	equal(t, 1, calls, "the barrier was not called exactly once")
	equal(t, string(before), string(marker()), "a failed barrier moved the sync marker")

	err = kv.Sync()
	isTrue(t, err != nil, "a store whose barrier failed reported a later sync")
	equal(t, string(before), string(marker()), "a sync after a failed barrier moved the sync marker")
	batch := kv.NewBatch()
	noErr(t, batch.Set([]byte("later"), []byte("value")))
	isTrue(t, batch.Commit(true) != nil, "a synced commit after a failed barrier was acknowledged")
}

// TestTheLogBarrierRunsOnEverySyncAndNeverWithoutOne: a passing barrier is called once per sync
// that vouches, and a store with none set syncs as before.
func TestTheLogBarrierRunsOnEverySyncAndNeverWithoutOne(t *testing.T) {
	kv, _ := openVouchedForTest(t)
	setDurably(t, kv, "no barrier yet")
	calls := 0
	kv.SetLogBarrier(func() error {
		calls++
		return nil
	})
	setUnsynced(t, kv, "one")
	noErr(t, kv.Sync())
	setDurably(t, kv, "two")
	equal(t, 2, calls, "the barrier was not called once per store sync")
	kv.SetLogBarrier(nil)
	setDurably(t, kv, "three")
	equal(t, 2, calls, "a removed barrier was called")
}
