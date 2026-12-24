package wire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/internal/storeimage"

	badger "github.com/dgraph-io/badger/v4"
)

// The power-cut tests of buffered durability. A buffered database acknowledges a write before its log
// entry is fsynced, and applies it to the store at once. What a power cut leaves is the store as the
// files were at the instant, and the log cut to what the last fsync covered. The invariant: the store
// holds nothing the log does not, so after the restart every pair record's WALCursor is at or below the
// log's last sequence, each client's surviving documents are a prefix of what it was answered, and the
// next append is given a sequence above every recorded cursor.

// durableLog follows the node's log files at each fsync, so a test can build the log a power cut leaves:
// the group commit's fsync flushes every byte in the file when it starts, so the sizes read as it starts
// are what the disk holds once it returns. The tests run no other writer while an image is taken.
type durableLog struct {
	mu    sync.Mutex
	dir   string
	sizes map[string]int64
}

func trackDurableLog(t *testing.T, node *Node, dir string) *durableLog {
	t.Helper()
	d := &durableLog{dir: filepath.Join(dir, "wal")}
	d.record()
	node.wal.SetFsyncHook(d.record)
	return d
}

func (d *durableLog) record() {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return
	}
	sizes := map[string]int64{}
	for _, entry := range entries {
		if info, err := entry.Info(); err == nil && info.Mode().IsRegular() {
			sizes[entry.Name()] = info.Size()
		}
	}
	d.mu.Lock()
	d.sizes = sizes
	d.mu.Unlock()
}

// cut returns the log files as a power cut leaves them: each file only as far as the last fsync covered.
// A file the last fsync did not know is a segment born after it, which holds only unsynced entries: the
// scenario is not the one the test means, so the test stops.
func (d *durableLog) cut(t *testing.T) map[string][]byte {
	t.Helper()
	d.mu.Lock()
	sizes := d.sizes
	d.mu.Unlock()
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		t.Fatalf("listing the log directory: %v", err)
	}
	files := map[string][]byte{}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		content, err := os.ReadFile(filepath.Join(d.dir, entry.Name()))
		if err != nil {
			t.Fatalf("reading log file %s: %v", entry.Name(), err)
		}
		size, known := sizes[entry.Name()]
		if !known {
			t.Fatalf("SCENARIO NOT REACHED: the log file %s was born after the last fsync", entry.Name())
		}
		files[entry.Name()] = content[:min(int64(len(content)), size)]
	}
	return files
}

// buildImage writes a node directory as a power cut leaves it: the node's other state as it is now, the
// store from captures, and the log cut to logFiles.
func buildImage(t *testing.T, dir string, logFiles map[string][]byte, store storeimage.Capture) string {
	t.Helper()
	image := t.TempDir()
	copyNodeExceptStore(t, dir, image)
	writeStoreImage(t, image, store)
	logDir := filepath.Join(image, "wal")
	entries, err := os.ReadDir(logDir)
	if err != nil {
		t.Fatalf("listing the image's log directory: %v", err)
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(logDir, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range logFiles {
		if err := os.WriteFile(filepath.Join(logDir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return image
}

// bufferedPowerCutRig is a node with one buffered database, whose window's clock stands still and whose
// flusher ticks only when the test says: no fsync happens that the test did not cause.
type bufferedPowerCutRig struct {
	t     *testing.T
	dir   string
	node  *Node
	log   *durableLog
	slot  uint16
	ids   func(client string, n int) string
	ticks chan time.Time
}

const powerCutDB = "log"

func openBufferedPowerCutRig(t *testing.T, memTableMB int) *bufferedPowerCutRig {
	t.Helper()
	dir := t.TempDir()
	node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir, MemTableMB: memTableMB}))
	if err != nil {
		t.Fatalf("opening the node in %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	ctx := context.Background()
	if _, err := node.CreateDatabaseWithOptions(ctx, CreateDatabaseRequest{Name: powerCutDB, RF: 1, Durability: "buffered"}); err != nil {
		t.Fatalf("creating the buffered database: %v", err)
	}
	if _, err := node.CreateBucket(ctx, powerCutDB, "Box", Field{Name: "Data", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	rig := &bufferedPowerCutRig{t: t, dir: dir, node: node, ticks: make(chan time.Time)}
	// Every id of the test lands in one slot, so the pair's record exists after the first write and the
	// rest are the buffered ones.
	rig.slot, err = PlacementOf(powerCutDB, "Box", "seed-0")
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	var foundMu sync.Mutex
	rig.ids = func(client string, n int) string {
		foundMu.Lock()
		defer foundMu.Unlock()
		key := fmt.Sprintf("%s-%d", client, n)
		if id, ok := found[key]; ok {
			return id
		}
		for probe := 0; ; probe++ {
			id := fmt.Sprintf("%s-%d-%d", client, n, probe)
			if slot, err := PlacementOf(powerCutDB, "Box", id); err == nil && slot == rig.slot {
				found[key] = id
				return id
			}
		}
	}
	// The window runs on the test's clock and ticks before its first acknowledgement.
	frozen := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	node.buffered.now = func() time.Time { return frozen }
	node.buffered.tick = func(time.Duration) (<-chan time.Time, func()) { return rig.ticks, func() {} }
	rig.log = trackDurableLog(t, node, dir)
	// The write that creates the pair's record takes the durable path, and so does every other write that
	// does not. From here on every insert of this slot is the buffered kind.
	if _, err := node.Insert(ctx, powerCutDB, "Box", bson.D{{Key: "_id_", Value: rig.ids("seed", 0)}, {Key: "Data", Value: "seed"}}); err != nil {
		t.Fatal(err)
	}
	return rig
}

// clientRun is two clients, each inserting its own documents one after the other: what each was answered,
// and how to stop them. limit documents each, or until finish when limit is 0.
type clientRun struct {
	mu       sync.Mutex
	answered map[string][]string
	attempts map[string]int
	stop     atomic.Bool
	wg       sync.WaitGroup
}

func (r *bufferedPowerCutRig) startClients(payload, limit int) *clientRun {
	run := &clientRun{answered: map[string][]string{}, attempts: map[string]int{}}
	data := strings.Repeat("d", payload)
	for _, client := range []string{"a", "b"} {
		run.wg.Add(1)
		go func() {
			defer run.wg.Done()
			for n := 0; !run.stop.Load() && (limit == 0 || n < limit); n++ {
				id := r.ids(client, n)
				run.mu.Lock()
				run.attempts[client]++
				run.mu.Unlock()
				if _, err := r.node.Insert(context.Background(), powerCutDB, "Box", bson.D{{Key: "_id_", Value: id}, {Key: "Data", Value: data}}); err != nil {
					return
				}
				run.mu.Lock()
				run.answered[client] = append(run.answered[client], id)
				run.mu.Unlock()
			}
		}()
	}
	return run
}

func (run *clientRun) finish() {
	run.stop.Store(true)
	run.wg.Wait()
}

// checkRestart opens the image and fails unless the log holds everything the store does: the pair
// records' cursors are at or below the log's last sequence, each client's surviving documents are a prefix
// of its documents in the order it sent them, and the next append is above every recorded cursor.
func (r *bufferedPowerCutRig) checkRestart(image string, clients []string, sent func(client string) []string) {
	t := r.t
	t.Helper()
	restarted, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: image, MemTableMB: 8}))
	if err != nil {
		t.Fatalf("the image does not reopen: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	last := restarted.wal.LastSequence()
	var highest uint64
	for _, record := range recordCursors(t, restarted.kv) {
		highest = max(highest, record.cursor)
		if record.cursor > last {
			t.Errorf("the store holds the pair record of slot %d at log cursor %d and the log ends at %d: the store holds a write the log does not, and the log will hand its sequence out again", record.key.slot, record.cursor, last)
		}
	}
	if highest == 0 {
		t.Fatal("SCENARIO NOT REACHED: the restarted store holds no pair record")
	}
	ctx := context.Background()
	for _, client := range clients {
		survivors := 0
		gap := false
		for _, id := range sent(client) {
			_, err := restarted.Get(ctx, powerCutDB, "Box", id)
			switch {
			case err == nil && gap:
				t.Errorf("client %s: document %s survived but an earlier one of its own did not: the survivors are not a prefix", client, id)
			case err == nil:
				survivors++
			default:
				gap = true
			}
		}
		t.Logf("client %s: %d of %d documents survived", client, survivors, len(sent(client)))
	}
	if _, err := restarted.Insert(ctx, powerCutDB, "Box", bson.D{{Key: "_id_", Value: r.ids("after", 0)}, {Key: "Data", Value: "after"}}); err != nil {
		t.Fatalf("an insert after the restart: %v", err)
	}
	if next := restarted.wal.LastSequence(); next <= highest {
		t.Errorf("the next append was given sequence %d, at or below the recorded cursor %d", next, highest)
	}
}

// TestABufferedPowerCutKeepsALogPrefixAndReusesNoCursor: what survives a
// power cut is a prefix of the log.
func TestABufferedPowerCutKeepsALogPrefixAndReusesNoCursor(t *testing.T) {
	sentOf := func(run *clientRun) func(string) []string {
		return func(client string) []string {
			run.mu.Lock()
			defer run.mu.Unlock()
			// What the client sent: everything answered and the one insert it had in flight.
			return append([]string(nil), run.answered[client]...)
		}
	}

	t.Run("marker", func(t *testing.T) {
		rig := openBufferedPowerCutRig(t, 8)
		run := rig.startClients(1<<10, 40)
		run.wg.Wait()
		if got := rig.node.wal.SyncedSequence(); got >= rig.node.wal.LastSequence() {
			t.Fatalf("SCENARIO NOT REACHED: the log is synced through %d of %d: no write is waiting for its fsync", got, rig.node.wal.LastSequence())
		}
		// A store sync with unsynced acknowledged writes in the store: the marker advance. The marker
		// barrier makes the log durable first. Without it the marker vouches commits the log lacks.
		if err := rig.node.kv.Sync(); err != nil {
			t.Fatal(err)
		}
		image := buildImage(t, rig.dir, rig.log.cut(t), takeStore(t, rig.dir))
		rig.checkRestart(image, []string{"a", "b"}, sentOf(run))
	})

	t.Run("flush", func(t *testing.T) {
		rig := openBufferedPowerCutRig(t, 8)
		type crashImage struct {
			store storeimage.Capture
			log   map[string][]byte
		}
		taken := make(chan crashImage, 1)
		var once sync.Once
		dir := rig.dir
		t.Cleanup(badger.SetFlushStepHook(func(step badger.FlushStep, flushing *badger.DB) {
			if step != badger.FlushTableNamed || filepath.Clean(flushing.Opts().Dir) != filepath.Join(dir, "badger") {
				return
			}
			once.Do(func() {
				store, err := storeimage.Take(filepath.Join(dir, "badger"))
				if err != nil {
					t.Error(err)
				}
				taken <- crashImage{store: store, log: rig.log.cut(t)}
			})
		}))
		run := rig.startClients(256<<10, 0)
		var image crashImage
		select {
		case image = <-taken:
		case <-time.After(120 * time.Second):
			run.finish()
			t.Fatal("SCENARIO NOT REACHED: no memtable flush named a table")
		}
		run.finish()
		cut := buildImage(t, rig.dir, image.log, image.store)
		rig.checkRestart(cut, []string{"a", "b"}, sentOf(run))
	})

	t.Run("close", func(t *testing.T) {
		rig := openBufferedPowerCutRig(t, 8)
		run := rig.startClients(1<<10, 40)
		run.wg.Wait()
		if got := rig.node.wal.SyncedSequence(); got >= rig.node.wal.LastSequence() {
			t.Fatalf("SCENARIO NOT REACHED: the log is synced through %d of %d", got, rig.node.wal.LastSequence())
		}
		rig.node.wal.FailWholeFileFsync(errors.New("fsync: input/output error"))
		cut := rig.log.cut(t)
		if err := rig.node.Close(); err == nil {
			t.Fatal("Close reported success although the log's closing fsync failed")
		}
		image := buildImage(t, rig.dir, cut, takeStore(t, rig.dir))
		if tables := tableFiles(takeStore(t, rig.dir)); tables != 0 {
			t.Errorf("the store wrote %d table(s) after the log's close failed: it flushed commits the log does not hold", tables)
		}
		rig.checkRestart(image, []string{"a", "b"}, sentOf(run))
	})
}
