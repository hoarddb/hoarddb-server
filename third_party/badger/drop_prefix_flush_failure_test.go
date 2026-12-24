/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDropPrefixFlushFailureDoesNotCrashNextWrite is BUG-0863's regression
// test: a DropPrefix whose own flush cannot create its table returned the
// error while leaving the active memtable both as db.mt and in db.imm. The
// restarted flusher then freed that memtable as if it were immutable, and the
// next write reached the freed arena and crashed the process. After the
// failed drop the active memtable must not be in db.imm, a following write
// must succeed or be refused, and keep-1 must survive a clean close and
// reopen.
func TestDropPrefixFlushFailureDoesNotCrashNextWrite(t *testing.T) {
	dir := t.TempDir()
	opts := getTestOptions(dir).WithMemTableSize(1 << 20).WithValueThreshold(1 << 10)
	db, err := Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(txn *Txn) error {
		if err := txn.Set([]byte("drop-1"), []byte("goes")); err != nil {
			return err
		}
		return txn.Set([]byte("keep-1"), []byte("stays"))
	}))

	blockTableFiles(t, db, 1)
	dropErr := db.DropPrefix([]byte("drop-"))
	require.Error(t, dropErr, "the drop reported success though its flush could not create its table")

	// Reading under db.lock avoids racing the restarted flusher. If it has
	// already removed the entry, the active memtable was freed and the write
	// below hits the pre-fix crash.
	db.lock.Lock()
	activeInImm := false
	for _, memtable := range db.imm {
		if memtable == db.mt {
			activeInImm = true
		}
	}
	db.lock.Unlock()
	require.False(t, activeInImm, "the active memtable is still in db.imm after the failed drop")

	for index := range 8 {
		key := fmt.Sprintf("after-%02d", index)
		err := db.Update(func(txn *Txn) error { return txn.Set([]byte(key), []byte("written")) })
		if err != nil {
			t.Logf("write %s refused after the failed drop: %v", key, err)
			break
		}
	}

	require.NoError(t, db.View(func(txn *Txn) error {
		_, err := txn.Get([]byte("keep-1"))
		return err
	}), "keep-1 was not readable after the failed drop")

	t.Logf("Close after the failed drop: %v", db.Close())
	reopened, err := Open(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	require.NoError(t, reopened.View(func(txn *Txn) error {
		_, err := txn.Get([]byte("keep-1"))
		return err
	}), "keep-1 was lost across the close and reopen after the failed drop")
}
