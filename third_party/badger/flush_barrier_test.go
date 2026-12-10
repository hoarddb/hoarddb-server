/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Added by the hoardDB project, 2026-12: the tests of the flush barrier, change 15 (hoardDB's
 * buffered durability). See hoardDB/third_party/README.md.
 */

package badger

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func openBarrierTestDB(t *testing.T) (*DB, Options) {
	t.Helper()
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	t.Cleanup(func() { removeDir(dir) })
	opt := getTestOptions(dir).WithMemTableSize(1 << 20).WithValueThreshold(1 << 10).WithValueLogFileSize(1 << 20).WithNumCompactors(0)
	db, err := Open(opt)
	require.NoError(t, err)
	return db, opt
}

// TestAFlushRunsTheBarrierBeforeTheTableIsNamed: the barrier is called on the flush path before the
// table file exists, so before the MANIFEST can name it. The order is read from the flush steps.
func TestAFlushRunsTheBarrierBeforeTheTableIsNamed(t *testing.T) {
	db, opt := openBarrierTestDB(t)
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, event)
	}
	t.Cleanup(SetFlushStepHook(func(step FlushStep, flushing *DB) {
		if filepath.Clean(flushing.Opts().Dir) == filepath.Clean(opt.Dir) {
			record(string(step))
		}
	}))
	db.SetFlushBarrier(func() error {
		record("barrier")
		return nil
	})
	require.NoError(t, writeUntilRotated(db, activeMemTable(db), "fill"))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(strings.Join(events, ","), string(FlushTableInLevelZero))
	}, 30*time.Second, 10*time.Millisecond, "SCENARIO NOT REACHED: no flush completed")
	require.NoError(t, db.Close())

	mu.Lock()
	defer mu.Unlock()
	barrier, synced, named := -1, -1, -1
	for index, event := range events {
		switch event {
		case "barrier":
			if barrier < 0 {
				barrier = index
			}
		case string(FlushTableSynced):
			if synced < 0 {
				synced = index
			}
		case string(FlushTableNamed):
			if named < 0 {
				named = index
			}
		}
	}
	require.GreaterOrEqual(t, barrier, 0, "the flush never called the barrier: %v", events)
	require.Less(t, barrier, synced, "the barrier ran after the table file was written: %v", events)
	require.Less(t, barrier, named, "the barrier ran after the MANIFEST named the table: %v", events)
}

// TestAFailedBarrierFailsTheFlushAndRefusesWrites: a barrier error is a failed flush, so change 4's
// retries and refusal apply, with the barrier's cause; a passing barrier lifts the refusal.
func TestAFailedBarrierFailsTheFlushAndRefusesWrites(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)
	db, err := Open(getTestOptions(dir).WithMemTableSize(8 << 20).WithNumMemtables(2))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	var failing atomic.Bool
	failing.Store(true)
	db.SetFlushBarrier(func() error {
		if failing.Load() {
			return errors.New("the log could not be synced")
		}
		return nil
	})
	refused := make(chan error, 1)
	go writeUntilRefused(db, 10000, refused)
	var refusal error
	select {
	case refusal = <-refused:
	case <-time.After(30 * time.Second):
		t.Fatal("no write was refused within 30 s: a failing barrier does not fail the flush")
	}
	require.ErrorIs(t, refusal, ErrWritesRefused)
	require.Contains(t, refusal.Error(), "the log could not be synced")
	require.ErrorIs(t, db.WriteRefusal(), ErrWritesRefused)

	failing.Store(false)
	require.Eventually(t, func() bool { return db.WriteRefusal() == nil }, 30*time.Second, 50*time.Millisecond,
		"the refusal was not lifted after the barrier passed")
}

// TestCloseLeavesMemtablesUnflushedWhenTheBarrierFails: Close with a failing barrier flushes nothing
// and keeps the memtable log, which the next open replays: nothing acknowledged is lost, and no table
// names a commit the barrier did not cover.
func TestCloseLeavesMemtablesUnflushedWhenTheBarrierFails(t *testing.T) {
	db, opt := openBarrierTestDB(t)
	for index := range 20 {
		setKey(t, db, fmt.Sprintf("kept-%02d", index))
	}
	var calls atomic.Int32
	db.SetFlushBarrier(func() error {
		calls.Add(1)
		return errors.New("the log could not be synced")
	})
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case err := <-closed:
		require.Error(t, err, "Close reported success with a memtable its barrier refused")
		require.Contains(t, err.Error(), "not flushed")
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return within 30 s")
	}
	require.Positive(t, calls.Load(), "Close never called the barrier")
	tables, err := filepath.Glob(filepath.Join(opt.Dir, "*.sst"))
	require.NoError(t, err)
	require.Empty(t, tables, "a table was written although the barrier failed")

	reopened, err := Open(opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	for index := range 20 {
		require.True(t, hasKey(t, reopened, fmt.Sprintf("kept-%02d", index)), "key %d was not replayed from the kept log", index)
	}
}

// TestNoBarrierIsUpstreamBehaviour: with no barrier set, and after one was removed, a flush runs as it
// always has.
func TestNoBarrierIsUpstreamBehaviour(t *testing.T) {
	db, _ := openBarrierTestDB(t)
	flushed := func() bool { return db.lc.levels[0].numTables() > 0 }
	require.NoError(t, writeUntilRotated(db, activeMemTable(db), "first"))
	require.Eventually(t, flushed, 30*time.Second, 10*time.Millisecond, "a flush with no barrier did not complete")

	var calls atomic.Int32
	db.SetFlushBarrier(func() error { calls.Add(1); return nil })
	db.SetFlushBarrier(nil)
	before := db.lc.levels[0].numTables()
	require.NoError(t, writeUntilRotated(db, activeMemTable(db), "second"))
	require.Eventually(t, func() bool { return db.lc.levels[0].numTables() > before }, 30*time.Second, 10*time.Millisecond,
		"a flush after the barrier was removed did not complete")
	require.Zero(t, calls.Load(), "a removed barrier was called")
	require.NoError(t, db.Close())
}
