/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Added by the hoardDB project: BUG-0875, a failed MANIFEST sync in a compaction.
 */

package badger

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// level0Priority asks levelsController.doCompact for a level-0 compaction, as
// the corrupt-block tests do: compactors are off, so the test drives it.
var level0Priority = compactionPriority{level: 0, score: 1.71, adjusted: 1.71}

// flushTwoLevelZeroTables writes two memtables' worth of keys and waits until
// both are flushed, so level 0 holds two tables.
func flushTwoLevelZeroTables(t *testing.T, db *DB) []string {
	t.Helper()
	written := fillUntilRotated(t, db, "first")
	written = append(written, fillUntilRotated(t, db, "second")...)
	deadline := time.Now().Add(30 * time.Second)
	for numImmutables(db) > 0 || db.lc.levels[0].numTables() < 2 {
		require.True(t, time.Now().Before(deadline), "SCENARIO NOT REACHED: level 0 did not get two tables")
		time.Sleep(10 * time.Millisecond)
	}
	return written
}

// TestAManifestSyncFailingOnceInACompactionLeavesAStoreThatReopens is
// BUG-0875's failing-first test. A compaction writes its new tables, then one
// MANIFEST change that creates them and deletes the old ones. The change is
// applied in memory and written before the sync, so a failed sync left a
// MANIFEST (memory, and here the file) naming tables the failed compaction
// then deleted and no longer naming the old ones: writes went on being
// acknowledged, Close returned nil, and the next Open failed with "file does
// not exist for table 3". The fix keeps the new tables' files and refuses every
// later compaction (ErrCompactionNotNamed), so whichever of the two MANIFEST states reached the
// disk, the next open finds every table its MANIFEST names. The second attempt, with the sync
// working again, is refused, not retried.
func TestAManifestSyncFailingOnceInACompactionLeavesAStoreThatReopens(t *testing.T) {
	dir := t.TempDir()
	opts := getTestOptions(dir).WithMemTableSize(1 << 20).WithValueThreshold(1 << 10).WithNumCompactors(0)
	db, err := Open(opts)
	require.NoError(t, err)
	written := flushTwoLevelZeroTables(t, db)

	failures := failManifestSyncOnce(t)
	compactErr := db.lc.doCompact(0, level0Priority)
	require.Equal(t, int32(1), failures.Load(), "SCENARIO NOT REACHED: the compaction did not sync the MANIFEST")
	require.Error(t, compactErr, "the compaction succeeded over a failed MANIFEST sync")

	// The sync works again, and a compaction is still refused: whether the MANIFEST names the new
	// tables or the old ones is not known.
	retryErr := db.lc.doCompact(0, level0Priority)
	require.ErrorIs(t, retryErr, ErrCompactionNotNamed, "a compaction ran after one failed to record itself in the MANIFEST")

	require.NoError(t, db.Update(func(txn *Txn) error { return txn.Set([]byte("after"), []byte("failure")) }))
	written = append(written, "after")
	t.Logf("Close after the failed compaction: %v", db.Close())

	reopened, err := Open(opts)
	require.NoError(t, err, "the store does not reopen after one failed MANIFEST sync in a compaction")
	defer func() { require.NoError(t, reopened.Close()) }()
	requireKeys(t, reopened, written)
}

// TestAManifestRecordLostAfterAFailedSyncInACompactionLeavesAStoreThatReopens is the other state
// the failed sync can leave: the record did not reach the disk (the failed record is cut out of the
// MANIFEST). The MANIFEST then names the old tables and not the new ones; the
// open deletes the kept new files as unreferenced, and every key is in the old tables.
func TestAManifestRecordLostAfterAFailedSyncInACompactionLeavesAStoreThatReopens(t *testing.T) {
	dir := t.TempDir()
	opts := getTestOptions(dir).WithMemTableSize(1 << 20).WithValueThreshold(1 << 10).WithNumCompactors(0)
	db, err := Open(opts)
	require.NoError(t, err)
	written := flushTwoLevelZeroTables(t, db)
	manifest := filepath.Join(dir, ManifestFilename)
	before, err := os.Stat(manifest)
	require.NoError(t, err)

	failures := failManifestSyncOnce(t)
	require.Error(t, db.lc.doCompact(0, level0Priority))
	require.Equal(t, int32(1), failures.Load(), "SCENARIO NOT REACHED: the compaction did not sync the MANIFEST")
	failed, err := os.Stat(manifest)
	require.NoError(t, err)
	require.Greater(t, failed.Size(), before.Size(), "SCENARIO NOT REACHED: the failed record is not in the file")
	t.Logf("Close after the failed compaction: %v", db.Close())
	// Close writes the flush of the active memtable after the failed record, so only the failed
	// record is cut out, not the file's tail.
	manifestBytes, err := os.ReadFile(manifest)
	require.NoError(t, err)
	spliced := append(append([]byte{}, manifestBytes[:before.Size()]...), manifestBytes[failed.Size():]...)
	require.NoError(t, os.WriteFile(manifest, spliced, 0o600))

	reopened, err := Open(opts)
	require.NoError(t, err, "the store does not reopen when the failed record did not reach the disk")
	defer func() { require.NoError(t, reopened.Close()) }()
	requireKeys(t, reopened, written)
}
