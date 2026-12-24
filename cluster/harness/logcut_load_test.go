package harness_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestTheAutomaticPassUnderSteadyLoad is BUG-0829 under load: a measurement, not a gate. Three nodes keep two
// copies of one database; two clients write steadily for HOARDDB_HARNESS_LOAD_SECONDS (default 600) while every
// node runs the pass with a small window and cap on small segments. Every 200 ms (the retention tick) each
// node's log is read from its directory and the run reports: removals by node; the longest run of consecutive
// samples in which the log was over its cap and nothing was removed (starvation is 10 or more); the log's bytes
// against the cap; and the latency of client writes, overall and for those that overlapped a removal (the
// removal lists the log directory under the log's mutex).
//
// The refusal keys of the pass are not observable from outside the node, so the run reports only what the log
// files and the removal stage show: "over the cap with no removal" is the observable stand-in for "the policy
// wants a removal and the pass made none", and it counts a tick the pass ran but a pair or a copy held as one.
// It runs only with HOARDDB_HARNESS_LOAD=1.
func TestTheAutomaticPassUnderSteadyLoad(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_LOAD") != "1" {
		t.Skip("set HOARDDB_HARNESS_LOAD=1 to run the load leg (10 minutes)")
	}
	seconds := 600
	if text := os.Getenv("HOARDDB_HARNESS_LOAD_SECONDS"); text != "" {
		parsed, err := strconv.Atoi(text)
		if err != nil || parsed < 5 {
			t.Fatalf("HOARDDB_HARNESS_LOAD_SECONDS is %q, want a number of seconds of 5 or more", text)
		}
		seconds = parsed
	}
	const (
		tick     = 200 * time.Millisecond
		segment  = 64 << 10
		capBytes = 512 << 10
		database = "load"
	)
	c := harness.NewCluster(t, 3, harness.Options{
		FastDetection: true, JoinerActivation: true, WCTimeout: 5 * time.Second,
		RetentionCheck: tick, LogSegmentBytes: segment,
		LogPolicy: &wire.LogPolicy{Window: 5 * time.Second, MaxBytes: capBytes},
	})
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
	replaceSeed(t, c, database, 2, 20)

	var removals sync.Map // node id to *atomic.Int64
	for _, id := range c.IDs() {
		removals.Store(id, new(atomic.Int64))
	}
	var lastRemoval atomic.Int64 // unix nanoseconds of the latest removal on any node
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if stage != "removed" {
			return
		}
		if counter, ok := removals.Load(id); ok {
			counter.(*atomic.Int64).Add(1)
		}
		lastRemoval.Store(time.Now().UnixNano())
	})
	defer restore()

	stop := make(chan struct{})
	var workers sync.WaitGroup
	var mu sync.Mutex
	var all, overlapping []time.Duration
	payload := strings.Repeat("x", 1024)
	for worker := range 2 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("w%d-%d", worker, i%200)
				began := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				owner, _, err := c.Node(c.Running()[0]).Owner(ctx, database, replaceBucket, id)
				if err == nil {
					_, err = c.Node(owner).Upsert(ctx, database, replaceBucket, docOf(id, payload))
				}
				cancel()
				if err != nil {
					continue
				}
				took := time.Since(began)
				removedDuring := lastRemoval.Load() >= began.UnixNano()
				mu.Lock()
				all = append(all, took)
				if removedDuring {
					overlapping = append(overlapping, took)
				}
				mu.Unlock()
			}
		}()
	}

	longest := map[string]int{}
	run := map[string]int{}
	previous := map[string]int64{}
	peakBytes := map[string]int64{}
	samples := 0
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(tick) // sleep-lint:allow the sampling interval until the deadline; the clock decides
		samples++
		for _, id := range c.IDs() {
			bytes := walBytes(t, c, id)
			peakBytes[id] = max(peakBytes[id], bytes)
			counter, _ := removals.Load(id)
			now := counter.(*atomic.Int64).Load()
			if bytes > capBytes && now == previous[id] {
				run[id]++
				longest[id] = max(longest[id], run[id])
			} else {
				run[id] = 0
			}
			previous[id] = now
		}
	}
	close(stop)
	workers.Wait()

	t.Logf("load leg: %d s, %d samples of %s, segments of %d KiB, cap %d KiB, window 5 s", seconds, samples, tick, segment>>10, capBytes>>10)
	for _, id := range c.IDs() {
		counter, _ := removals.Load(id)
		t.Logf("%s: %d removals; peak log %d KiB (cap %d KiB); longest run of samples over the cap with no removal: %d (starvation is 10 or more)",
			id, counter.(*atomic.Int64).Load(), peakBytes[id]>>10, capBytes>>10, longest[id])
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("writes: %d acknowledged; latency %s; %d of them overlapped a removal; latency of those %s", len(all), latencySummary(all), len(overlapping), latencySummary(overlapping))
}

// walBytes is the size of the segment files of a node's log, spare included.
func walBytes(t *testing.T, c *harness.Cluster, id string) int64 {
	t.Helper()
	var total int64
	for _, name := range cutLogFiles(t, c, id) {
		info, err := os.Stat(filepath.Join(c.DataDir(id), "wal", name))
		if err != nil {
			continue // a segment removed between the listing and the stat
		}
		total += info.Size()
	}
	return total
}

// latencySummary is the median, 99th percentile and maximum of durations.
func latencySummary(durations []time.Duration) string {
	if len(durations) == 0 {
		return "none"
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)
	return fmt.Sprintf("p50 %s, p99 %s, max %s", sorted[len(sorted)/2], sorted[len(sorted)*99/100], sorted[len(sorted)-1])
}
