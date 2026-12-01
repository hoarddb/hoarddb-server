package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestRestoreTwiceConverges: restoring one dump twice into one bucket leaves
// the count unchanged. It guards the restore sender: once insert refuses an
// existing _id_, a restore that still sent PUT would fail its second run.
func TestRestoreTwiceConverges(t *testing.T) {
	for _, bucketType := range []BucketType{BucketTypeHash, BucketTypeBTree} {
		t.Run(string(bucketType), func(t *testing.T) {
			s := newTestServer(t)
			ctx := rootContext()
			bucket := "twice_" + string(bucketType)
			createTestBucket(t, s, "app", bucket, bucketType)
			for _, key := range []string{"a", "b", "c"} {
				if _, err := s.Insert(InsertRequest{Database: "app", Bucket: bucket, Key: key, Data: map[string]interface{}{"tag": "v1"}}); err != nil {
					t.Fatalf("insert %s: %v", key, err)
				}
			}
			manifest, raw := dumpBucketRaw(t, s, ctx, "app", bucket, 3)
			req := restoreRequestFromManifest(manifest, int64(len(raw)), false)
			for run := 1; run <= 2; run++ {
				_, done, msg := restoreBucketRaw(t, s, ctx, req, raw, 3)
				if msg != "" {
					t.Fatalf("restore run %d refused: %s", run, msg)
				}
				if done.Applied != 3 {
					t.Fatalf("restore run %d applied %d, want 3", run, done.Applied)
				}
			}
			count, err := s.Count(CountRequest{Database: "app", Bucket: bucket})
			if err != nil {
				t.Fatalf("count: %v", err)
			}
			if count.Count != 3 {
				t.Fatalf("bucket holds %d documents after two restores of one dump, want 3", count.Count)
			}
		})
	}
}

// TestRepairFenceMatchesUpsert: isRepairPut is true for an UPSERT entry
// carrying repair_bound and false for a PUT carrying it, because the repair
// is a replace and a PUT with the field is a client write the door refuses.
func TestRepairFenceMatchesUpsert(t *testing.T) {
	payload, err := bson.Marshal(InsertRequest{Database: testDatabase, Bucket: testBucket, Key: "k1",
		Data: map[string]interface{}{"n": 1}, RepairBound: 7})
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	if !isRepairPut(ReplEntry{Op: int32(transport.OpUpsert), Payload: payload}) {
		t.Errorf("isRepairPut(UPSERT with repair_bound) = false, want true")
	}
	if isRepairPut(ReplEntry{Op: int32(transport.OpPut), Payload: payload}) {
		t.Errorf("isRepairPut(PUT with repair_bound) = true, want false")
	}
}
