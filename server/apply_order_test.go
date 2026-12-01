package server

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 7 of the shared-storage build: same-bucket applies happen in sequence
// order, and nothing is held across the WAL append.

// BenchmarkSameBucketWritersOrdered measures 64 concurrent writers of one
// bucket through the owner's write path (Cluster.applyAsOwner, which is where
// the ordering lives), reporting p50 and p99 per write: the cost of ordering
// same-bucket applies that the fix owes. It calls the
// write path directly rather than through 64 client connections, which the
// per-address connection cap (64, one already taken by the harness) refuses.
func BenchmarkSameBucketWritersOrdered(b *testing.B) {
	tc := newTestCluster(b, 2, 1)
	defer tc.stop()
	tc.ok(0, transport.OpCreateDB, CreateDatabaseRequest{Name: testDatabase})
	tc.ok(0, transport.OpCreateBucket, CreateBucketRequest{Database: testDatabase, Name: testBucket, Type: BucketTypeHash})
	owner, err := tc.nodes[0].server.core.cluster.Owner(placementOf(testDatabase, testBucket))
	if err != nil {
		b.Fatalf("owner: %v", err)
	}
	ownerCluster := tc.nodes[nodeIndexByAddr(b, tc.addrs, owner.ID)].server.core.cluster
	payload, err := bson.Marshal(putRequest(testBucket, "k"))
	if err != nil {
		b.Fatalf("marshal put: %v", err)
	}

	const writers = 64
	latencies := make([][]time.Duration, writers)
	var next atomic.Int64
	b.ResetTimer()
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for next.Add(1) <= int64(b.N) {
				began := time.Now()
				_, err := ownerCluster.applyAsOwner(context.Background(), ReplEntry{
					Op: int32(transport.OpPut), Bucket: testBucket, Key: []byte("k"), Payload: payload,
				}, placementOf(testDatabase, testBucket), WcOne)
				if err != nil {
					b.Errorf("write failed: %v", err)
					return
				}
				latencies[w] = append(latencies[w], time.Since(began))
			}
		}(w)
	}
	wg.Wait()
	b.StopTimer()
	var all []time.Duration
	for _, l := range latencies {
		all = append(all, l...)
	}
	if len(all) == 0 {
		return
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	b.ReportMetric(float64(all[len(all)/2].Microseconds()), "p50-µs")
	b.ReportMetric(float64(all[len(all)*99/100].Microseconds()), "p99-µs")
}

// TestApplyTurnFollowsTheAssignedSequence: two writes can open their tickets
// before either appends, with one floor, and the one whose append lands second
// gets the higher sequence. Its turn must wait for the other's apply, not come
// because the two floors were equal when it opened.
func TestApplyTurnFollowsTheAssignedSequence(t *testing.T) {
	var entry fenceEntry
	turnCame := func(ticket *applyTicket) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		return entry.waitApplyTurn(ctx, ticket) == nil
	}
	// An earlier write, seq 10, still applying while the two open at floor 11.
	earlier := entry.openApply(func() uint64 { return 9 })
	entry.assignApply(earlier, 10)
	lastSeq := func() uint64 { return 10 }
	first := entry.openApply(lastSeq)
	second := entry.openApply(lastSeq)
	// Its apply ends while neither of the two has appended: both floors are 11.
	entry.closeApply(earlier)

	entry.assignApply(first, 12)
	if turnCame(first) {
		t.Fatal("a write at seq 12 got its turn while another write of the bucket could still be seq 11")
	}
	entry.assignApply(second, 11)
	if !turnCame(second) {
		t.Fatal("the write at seq 11 did not get its turn with nothing below it")
	}
	if turnCame(first) {
		t.Fatal("the write at seq 12 got its turn before seq 11 applied")
	}
	entry.closeApply(second)
	if !turnCame(first) {
		t.Fatal("the write at seq 12 did not get its turn once seq 11 applied")
	}
	entry.closeApply(first)
}
