package server

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Tests of a bucket's own replication factor: where it is placed, that the
// node learns the factor before it decides what it holds, and that a read
// never trusts a placement the node has no evidence for. Ported from the
// branch's 17dd938; every test below carries the one-line re-aim in its doc
// comment.

// waitForServing polls until exactly want nodes serve the bucket from an open
// store.
func waitForServing(t *testing.T, tc *testCluster, database, bucket string, want int) {
	t.Helper()

	deadline := time.Now().Add(15 * time.Second)
	for {
		serving := 0
		for _, node := range tc.nodes {
			if node.server.core.bucketStoreOpen(database, bucket) {
				serving++
			}
		}
		if serving == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d nodes serve %s.%s, want %d", serving, database, bucket, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// restartNodeAfterEditingItsWAL stops one node, lets edit append to its
// write-ahead log while nothing has it open, and starts it again on the same
// data directory. It is how a test builds "the create is in the log and the
// catalog never got it" without racing a crash.
func restartNodeAfterEditingItsWAL(t *testing.T, tc *testCluster, index int, edit func(wal *storage.WAL)) *testNode {
	t.Helper()

	dataDir := tc.nodes[index].cfg.Storage.DataDir
	if tc.nodes[index].client != nil {
		_ = tc.nodes[index].client.Close()
		tc.nodes[index].client = nil
	}
	if err := tc.nodes[index].server.Stop(); err != nil {
		t.Fatalf("stop node %d: %v", index+1, err)
	}
	tc.nodes[index].server = nil

	wal, err := storage.OpenWAL(filepath.Join(dataDir, "wal"), nil)
	if err != nil {
		t.Fatalf("opening node %d's WAL: %v", index+1, err)
	}
	edit(wal)
	if err := wal.Close(); err != nil {
		t.Fatalf("closing node %d's WAL: %v", index+1, err)
	}

	restarted := tc.startNode(index, filepath.Dir(dataDir), tc.token)
	tc.nodes[index] = restarted
	return restarted
}

// appendCreateBucketToWAL puts a create in the log exactly as a replicated
// create is logged, without committing it to the catalog.
func appendCreateBucketToWAL(t *testing.T, wal *storage.WAL, database, bucket string, factor int) {
	t.Helper()

	for _, step := range []struct {
		op      transport.Opcode
		bucket  string
		payload any
	}{
		{transport.OpCreateDB, "", CreateDatabaseRequest{Name: database}},
		{transport.OpCreateBucket, bucket, CreateBucketRequest{Database: database, Name: bucket, Type: BucketTypeHash, ReplicationFactor: factor}},
	} {
		payload, err := bson.Marshal(step.payload)
		if err != nil {
			t.Fatalf("encoding the %s entry: %v", step.op, err)
		}
		if _, err := wal.Append(step.bucket, uint8(step.op), nil, payload); err != nil {
			t.Fatalf("appending the %s entry to the WAL: %v", step.op, err)
		}
	}
}

// TestRecordingAFactorCostsTheSameWithAHundredThousandRecorded is T-43. The
// registry is mutated in place under the ring's lock, so recording one factor
// must not depend on how many are recorded: a copy of the whole map per DDL
// would make a scripted create of 10^6 buckets quadratic. It also reports
// what the registry costs per entry (spec §17.3), measured and not counted.
func TestRecordingAFactorCostsTheSameWithAHundredThousandRecorded(t *testing.T) {
	const recorded = 100_000
	newRegistry := func() *Cluster { return &Cluster{bucketFactors: make(map[placementKey]int32)} }

	// The registry is filled first, before anything else allocates, and read
	// with the collector's help on both sides: what stays live is the map and
	// the key strings it retains. Names are 12 and 41 characters, a short
	// bucket name and a uuid-sized one.
	//
	// The first pass is discarded: a process that has run other tests carries
	// unswept garbage and a warm allocator, and the first delta read 24 bytes
	// where the settled figure is 58 (measured, three runs).
	perEntry := map[string]float64{}
	for pass := 0; pass < 2; pass++ {
		for _, name := range []struct {
			label string
			of    func(i int) string
		}{
			{"12-char names", func(i int) string { return fmt.Sprintf("bucket-%06d", i) }},
			{"41-char names", func(i int) string { return fmt.Sprintf("user-%036d", i) }},
		} {
			loaded := newRegistry()
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := 0; i < recorded; i++ {
				loaded.recordBucketFactor(placementOf("app", name.of(i)), 3)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(loaded)
			perEntry[name.label] = float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / recorded
		}
	}

	probes := make([]placementKey, 200)
	for i := range probes {
		probes[i] = placementOf("probe", fmt.Sprintf("bucket-%03d", i))
	}
	cost := func(c *Cluster) float64 {
		next := 0
		return testing.AllocsPerRun(100, func() {
			c.recordBucketFactor(probes[next], 3)
			next++
		})
	}
	empty := cost(newRegistry())
	full := newRegistry()
	for i := 0; i < recorded; i++ {
		full.recordBucketFactor(placementOf("app", fmt.Sprintf("bucket-%06d", i)), 3)
	}
	loadedCost := cost(full)

	t.Logf("registry at %d entries: %.1f bytes per entry with 12-character bucket names, %.1f with 41-character ones (live heap, measured); "+
		"allocations to record one: %.0f on an empty registry, %.0f on a full one",
		recorded, perEntry["12-char names"], perEntry["41-char names"], empty, loadedCost)
	if loadedCost > empty {
		t.Fatalf("recording a factor allocates %.0f times with %d recorded and %.0f times with none", loadedCost, recorded, empty)
	}
}
