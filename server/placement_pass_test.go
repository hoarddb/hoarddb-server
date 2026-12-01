package server

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/storage"
)

// Dispatch 9, step 9.5: the placement pass (T-119).

// recordedPlacementMarks reads every mark a node's store holds, by placement
// key.
func recordedPlacementMarks(t *testing.T, kv storage.KV) map[string]placementMarks {
	t.Helper()
	prefix := placementPrefix()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	iterator := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: keyPrefixEnd(prefix)})
	defer iterator.Close()
	marks := make(map[string]placementMarks)
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
		suffix := string(iterator.Key()[len(prefix):])
		if suffix == "" {
			continue
		}
		stored, err := iterator.Value()
		if err != nil {
			t.Fatalf("reading a placement mark: %v", err)
		}
		var mark placementMarks
		if err := bson.Unmarshal(stored, &mark); err != nil {
			t.Fatalf("decoding a placement mark: %v", err)
		}
		marks[suffix] = mark
	}
	return marks
}

// TestPlacementPassAtAHundredThousandBuckets reports how long the pass takes
// over 100,000 held buckets (build doc §6 item 5; SA-9.2 stops at a second).
// It runs only when HOARDDB_MEASURE_PLACEMENT is set: it creates 100,000
// buckets.
func TestPlacementPassAtAHundredThousandBuckets(t *testing.T) {
	if os.Getenv("HOARDDB_MEASURE_PLACEMENT") == "" {
		t.Skip("set HOARDDB_MEASURE_PLACEMENT=1 to measure the placement pass at 100,000 buckets")
	}
	const buckets = 100_000
	dataDir := t.TempDir()
	kv, err := storage.OpenBadgerKV(filepath.Join(dataDir, "store"), storage.BadgerTuning{MemTableMB: 64}, nil)
	if err != nil {
		t.Fatalf("opening the node store: %v", err)
	}
	defer func() { _ = kv.Close() }()
	s := newKVFaultServer(dataDir, kv)
	created := time.Now()
	for i := 0; i < buckets; i++ {
		if resp, err := s.CreateBucket(CreateBucketRequest{Database: testDatabase, Name: fmt.Sprintf("b%06d", i), Type: BucketTypeHash}); err != nil || !resp.Success {
			t.Fatalf("creating bucket %d: %+v, %v", i, resp, err)
		}
	}
	t.Logf("created %d buckets in %s", buckets, time.Since(created).Round(time.Millisecond))
	c := retentionTestCluster(t, s, dataDir)
	defer c.cancel()
	c.rf = 2
	self := c.self.ID
	three := []ring.Node{{ID: self, Addr: self}, {ID: "127.0.0.1:2", Addr: "127.0.0.1:2"}, {ID: "127.0.0.1:3", Addr: "127.0.0.1:3"}}
	four := append(append([]ring.Node(nil), three...), ring.Node{ID: "127.0.0.1:4", Addr: "127.0.0.1:4"})
	if err := c.recordMembership(1, three); err != nil {
		t.Fatalf("recording epoch 1: %v", err)
	}
	if err := c.recordMembership(2, four); err != nil {
		t.Fatalf("recording epoch 2: %v", err)
	}
	began := time.Now()
	if err := c.placementPass(2); err != nil {
		t.Fatalf("the pass: %v", err)
	}
	took := time.Since(began)
	marked := len(recordedPlacementMarks(t, s.kv))
	t.Logf("placement pass over %d held buckets: %s, %d marked", buckets, took.Round(time.Millisecond), marked)
	if took > time.Second {
		t.Errorf("the placement pass took %s over %d buckets; SA-9.2 stops above one second", took, buckets)
	}
}
