package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The legacy state file's import runs at every start of every node
// (importLegacyReplicationState, called by newService), so these tests hold it
// on its own: the store records are read straight from the store, as
// requireLegacyFixturePositionsStored does, because nothing loads them into
// memory any more.

// requireLegacyFixturePositionsStored reads the three positions the legacy
// fixture holds straight out of the node store. Nothing loads them into memory,
// so the store records are the only evidence that the start imported them.
func requireLegacyFixturePositionsStored(t *testing.T, kv storage.KV, when string) {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	stored, err := snapshot.Get(positionKey(legacyFixtureApplied))
	if err != nil {
		t.Fatalf("%s: the store holds no position for %s: %v", when, legacyFixtureApplied, err)
	}
	var position positionRecord
	if err := bson.Unmarshal(stored, &position); err != nil {
		t.Fatalf("%s: decoding the stored position of %s: %v", when, legacyFixtureApplied, err)
	}
	if position.AppliedThrough != 41 {
		t.Errorf("%s: the store's applied position of %s is %d, want the file's 41", when, legacyFixtureApplied, position.AppliedThrough)
	}
	for _, floor := range []struct {
		when  string
		key   []byte
		value uint64
	}{
		{when: "db1/users", key: seededKey(legacyFixtureSeeded, "db1", "users"), value: 30},
		{when: "logs by bare name", key: legacySeededKey(legacyFixtureBare, "logs"), value: 12},
	} {
		stored, err := snapshot.Get(floor.key)
		if err != nil {
			t.Fatalf("%s: the store holds no snapshot position for %s: %v", when, floor.when, err)
		}
		got, err := decodeFloor(stored)
		if err != nil {
			t.Fatalf("%s: decoding the stored snapshot position of %s: %v", when, floor.when, err)
		}
		if got != floor.value {
			t.Errorf("%s: the store's snapshot position of %s is %d, want the file's %d", when, floor.when, got, floor.value)
		}
	}
}

// legacyStateFixture is the replication_state.bson the starting tree wrote, for
// these positions; server/testdata/replication_state_before_positions.generator.txt
// says how it was made.
const (
	legacyFixtureApplied = "node-a:7000"
	legacyFixtureSeeded  = "node-a:7000"
	legacyFixtureBare    = "node-b:7000"
)

// openPositionTestStore opens a node store in dir, closed when the test ends.
func openPositionTestStore(t *testing.T, dir string) storage.KV {
	t.Helper()
	kv, err := storage.OpenBadgerKV(filepath.Join(dir, "store"), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("opening the test node store: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the test node store: %v", err)
		}
	})
	return kv
}

// commitCountingKV counts the batches committed through it and how many of
// them were synced.
type commitCountingKV struct {
	storage.KV
	// smallBatchLimit, when set, is the MaxBatchBytes the store reports.
	smallBatchLimit int64
	mu              sync.Mutex
	commits         int
	synced          int
}

func (kv *commitCountingKV) NewBatch() storage.KVBatch {
	return &commitCountingBatch{KVBatch: kv.KV.NewBatch(), owner: kv}
}

func (kv *commitCountingKV) MaxBatchBytes() int64 {
	if kv.smallBatchLimit > 0 {
		return kv.smallBatchLimit
	}
	return kv.KV.MaxBatchBytes()
}

// reset forgets what has been counted so far.
func (kv *commitCountingKV) reset() {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.commits, kv.synced = 0, 0
}

type commitCountingBatch struct {
	storage.KVBatch
	owner *commitCountingKV
}

func (batch *commitCountingBatch) Commit(sync bool) error {
	if err := batch.KVBatch.Commit(sync); err != nil {
		return err
	}
	batch.owner.mu.Lock()
	defer batch.owner.mu.Unlock()
	batch.owner.commits++
	if sync {
		batch.owner.synced++
	}
	return nil
}

// installLegacyStateFixture puts the fixture where a start looks for it and
// returns its path.
func installLegacyStateFixture(t *testing.T, dataDir string) string {
	t.Helper()
	fixture, err := os.ReadFile(filepath.Join("testdata", "replication_state_before_positions.bson"))
	if err != nil {
		t.Fatalf("reading the legacy state fixture: %v", err)
	}
	statePath := replicationStatePath(dataDir)
	if err := os.WriteFile(statePath, fixture, 0o644); err != nil {
		t.Fatalf("installing the legacy state fixture: %v", err)
	}
	return statePath
}

// storedFloor is the snapshot position the store holds under key.
func storedFloor(t *testing.T, kv storage.KV, key []byte) uint64 {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	stored, err := snapshot.Get(key)
	if err != nil {
		t.Fatalf("the store holds no snapshot position under %x: %v", key, err)
	}
	floor, err := decodeFloor(stored)
	if err != nil {
		t.Fatalf("decoding the snapshot position under %x: %v", key, err)
	}
	return floor
}

// TestTheLegacyStateFileIsImportedOnce: a state file written by the previous
// build is read into the store by the first start, in one synced batch, and
// then deleted, not renamed: a sealed node must not keep a plaintext copy of
// its peers' ids and bucket names. The second start finds the positions in the
// store and no file.
func TestTheLegacyStateFileIsImportedOnce(t *testing.T) {
	dataDir := t.TempDir()
	store := &commitCountingKV{KV: openPositionTestStore(t, t.TempDir())}
	statePath := installLegacyStateFixture(t, dataDir)

	if err := importLegacyReplicationState(dataDir, store, quietLogger(), nil); err != nil {
		t.Fatalf("first start: %v", err)
	}
	requireLegacyFixturePositionsStored(t, store, "first start")
	if store.commits != 1 || store.synced != 1 {
		t.Errorf("the import made %d commits, %d synced; want one batch, synced", store.commits, store.synced)
	}
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the legacy state file is still in place after the first start: %v", err)
	}
	if leftovers, err := filepath.Glob(filepath.Join(dataDir, "replication_state.bson*")); err != nil || len(leftovers) != 0 {
		t.Errorf("the data directory keeps a copy of the legacy state after the import: %v (%v)", leftovers, err)
	}

	store.reset()
	if err := importLegacyReplicationState(dataDir, store, quietLogger(), nil); err != nil {
		t.Fatalf("second start: %v", err)
	}
	requireLegacyFixturePositionsStored(t, store, "second start")
	if store.commits != 0 {
		t.Errorf("the second start wrote %d batches; it has nothing to import", store.commits)
	}
}

// TestACrashBetweenTheImportSyncAndTheDeleteImportsNothingTwice is the window
// between the two steps: the positions are durable and the file has not been
// deleted. The next start finds the file again. It must neither lower a
// position the store has moved to in the meantime nor lose one of the file's.
// A delete that fails stops the start and says what to remove.
func TestACrashBetweenTheImportSyncAndTheDeleteImportsNothingTwice(t *testing.T) {
	dataDir := t.TempDir()
	kv := openPositionTestStore(t, t.TempDir())
	statePath := installLegacyStateFixture(t, dataDir)

	err := importLegacyReplicationState(dataDir, kv, quietLogger(), func(string) error {
		return errors.New("power cut before the delete")
	})
	if err == nil || !strings.Contains(err.Error(), statePath) || !strings.Contains(err.Error(), "remove") {
		t.Fatalf("a start that cannot delete the legacy state must stop and name the file to remove, got: %v", err)
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("the file should still be in place after the simulated crash: %v", err)
	}

	// The store's position then moved on, past the file's 41.
	moved, err := bson.Marshal(positionRecord{AppliedThrough: 90})
	if err != nil {
		t.Fatal(err)
	}
	batch := kv.NewBatch()
	if err := batch.Set(positionKey(legacyFixtureApplied), moved); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("moving the stored position on: %v", err)
	}

	if err := importLegacyReplicationState(dataDir, kv, quietLogger(), nil); err != nil {
		t.Fatalf("the start after the crash: %v", err)
	}
	snapshot := kv.NewSnapshot()
	stored, err := snapshot.Get(positionKey(legacyFixtureApplied))
	snapshot.Discard()
	if err != nil {
		t.Fatalf("the store lost the position of %s: %v", legacyFixtureApplied, err)
	}
	var position positionRecord
	if err := bson.Unmarshal(stored, &position); err != nil {
		t.Fatal(err)
	}
	if position.AppliedThrough != 90 {
		t.Errorf("the applied position of %s is %d after the file was imported a second time, want 90: the second import lowered it",
			legacyFixtureApplied, position.AppliedThrough)
	}
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the second start did not delete the file: %v", err)
	}
	if leftovers, err := filepath.Glob(filepath.Join(dataDir, "replication_state.bson*")); err != nil || len(leftovers) != 0 {
		t.Errorf("the data directory keeps a copy of the legacy state: %v (%v)", leftovers, err)
	}
	if floor := storedFloor(t, kv, legacySeededKey(legacyFixtureBare, "logs")); floor != 12 {
		t.Errorf("the bare-name snapshot position of logs from %s is %d after the second import, want the file's 12", legacyFixtureBare, floor)
	}
	if floor := storedFloor(t, kv, seededKey(legacyFixtureSeeded, "db1", "users")); floor != 30 {
		t.Errorf("the snapshot position of db1/users from %s is %d after the second import, want the file's 30", legacyFixtureSeeded, floor)
	}
}

// TestAnUnreadableLegacyStateFileStopsTheStart: a state file that does not
// decode holds positions nobody can read. Starting without them is the
// operator's call, not the server's: the start stops, names the file, says what
// is lost and how to accept it, and leaves the file where it is. After the
// operator moves it aside, the import finds nothing and the node starts.
func TestAnUnreadableLegacyStateFileStopsTheStart(t *testing.T) {
	dataDir := t.TempDir()
	kv := openPositionTestStore(t, t.TempDir())
	statePath := replicationStatePath(dataDir)
	unreadable := []byte("this is not a BSON document")
	if err := os.WriteFile(statePath, unreadable, 0o644); err != nil {
		t.Fatalf("writing the unreadable state file: %v", err)
	}

	err := importLegacyReplicationState(dataDir, kv, quietLogger(), nil)
	if err == nil {
		t.Fatal("a start over an unreadable legacy state file went ahead")
	}
	movedAside := statePath + ".unreadable"
	for _, want := range []string{
		statePath,
		"snapshot positions",
		"applied twice",
		fmt.Sprintf("mv %s %s", statePath, movedAside),
		"encrypted",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q:\n%v", want, err)
		}
	}
	if kept, readErr := os.ReadFile(statePath); readErr != nil || string(kept) != string(unreadable) {
		t.Errorf("the refused start did not leave the file as it was: %q, %v", kept, readErr)
	}
	if _, statErr := os.Stat(movedAside); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the server moved the file aside itself; that is the operator's decision: %v", statErr)
	}

	if err := os.Rename(statePath, movedAside); err != nil {
		t.Fatalf("moving the file aside, as the message says: %v", err)
	}
	if err := importLegacyReplicationState(dataDir, kv, quietLogger(), nil); err != nil {
		t.Fatalf("the start after the file was moved aside: %v", err)
	}
	if kept, readErr := os.ReadFile(movedAside); readErr != nil || string(kept) != string(unreadable) {
		t.Errorf("the start touched the moved-aside file: %q, %v", kept, readErr)
	}
}

// TestAnImportTooBigForOneBatchIsCommittedInPieces: a state file that held a
// position per bucket ever seeded can be bigger than the store commits
// atomically. The pieces are each a raise, so they may land in any number and
// the last is the synced one.
func TestAnImportTooBigForOneBatchIsCommittedInPieces(t *testing.T) {
	const source = "192.0.2.1:7000"
	seeded := make(map[string]uint64)
	for position := 0; position < 500; position++ {
		seeded["app"+seededStateKeySeparator+fmt.Sprintf("bucket-%03d", position)] = uint64(position + 1)
	}
	stateBytes, err := bson.Marshal(replicationState{AppliedFrom: map[string]uint64{source: 7}, SeededThrough: map[string]map[string]uint64{source: seeded}})
	if err != nil {
		t.Fatalf("marshaling the state file: %v", err)
	}
	dataDir := t.TempDir()
	store := &commitCountingKV{KV: openPositionTestStore(t, t.TempDir()), smallBatchLimit: 4096}
	if err := os.WriteFile(replicationStatePath(dataDir), stateBytes, 0o644); err != nil {
		t.Fatalf("writing the state file: %v", err)
	}
	if err := importLegacyReplicationState(dataDir, store, quietLogger(), nil); err != nil {
		t.Fatalf("importing: %v", err)
	}
	if store.commits < 2 || store.synced != 1 {
		t.Errorf("the import made %d commits, %d synced; want several pieces and exactly the last one synced", store.commits, store.synced)
	}
	for position := 0; position < 500; position++ {
		bucket := fmt.Sprintf("bucket-%03d", position)
		if got := storedFloor(t, store, seededKey(source, "app", bucket)); got != uint64(position+1) {
			t.Fatalf("snapshot position of app/%s = %d, want %d", bucket, got, position+1)
		}
	}
}
