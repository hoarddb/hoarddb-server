package wire

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ringBatchPushes is n pushes of b1's Queue, labelled from prefix.
func ringBatchPushes(t *testing.T, env *u66Env, prefix string, n int) []RingKeyedRequest {
	t.Helper()
	requests := make([]RingKeyedRequest, n)
	for i := range requests {
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, fmt.Sprint(prefix, i))) })
		requests[i] = env.verb(t, "b1", "Queue", cluster.VerbPush, arg)
	}
	return requests
}

// captureRingServer is a RingOption that hands the test the server it configures.
func captureRingServer(into **ringServer) RingOption {
	return func(s *ringServer) { *into = s }
}

// TestARingBatchReusesItsWorkersAcrossFrames: [FAIL-FIRST: runGroup started a goroutine per operation]. A frame's
// operations on one pair run concurrently until their shared flush returns, each on a goroutine of its own. A
// fresh goroutine grows its stack through the whole write path on every operation (about 13% of a seed's CPU,
// runtime.copystack under the verb arg decode, profile of 2026-11-25), so the server keeps the goroutines of
// finished operations and hands them the next ones. A second frame of the same size starts almost none.
func TestARingBatchReusesItsWorkersAcrossFrames(t *testing.T) {
	node, _ := u63Fresh(t)
	var server *ringServer
	env := u66ServeWith(t, node, captureRingServer(&server))
	c := env.login(t)
	// A slow flush keeps every operation of a frame in flight at once, so the first frame needs a worker per
	// operation whatever GOMAXPROCS is; without it a one-CPU run starts two workers and proves nothing.
	env.node.wal.SetFsyncHook(func() { time.Sleep(50 * time.Millisecond) })
	t.Cleanup(func() { env.node.wal.SetFsyncHook(nil) })
	const n = 12
	if reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(ringBatchPushes(t, env, "first", n)...)}), n); reply.Outcome != "ok" {
		t.Fatalf("first frame: outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	afterFirst := server.batchWorkers.started.Load()
	if afterFirst < n/2 {
		t.Fatalf("the first frame of %d operations started %d workers, want at least %d: the test needs them in flight together", n, afterFirst, n/2)
	}
	if reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(ringBatchPushes(t, env, "second", n)...)}), n); reply.Outcome != "ok" {
		t.Fatalf("second frame: outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	fresh := server.batchWorkers.started.Load() - afterFirst
	t.Logf("first frame started %d workers, the second %d", afterFirst, fresh)
	// The second frame needs at most as many at once as the first; a worker still finishing its last answer when
	// the frame starts is not idle yet, so allow a few.
	if fresh > 3 {
		t.Fatalf("the second frame of %d operations started %d new workers, want at most 3: workers are not reused", n, fresh)
	}
	env.node.wal.SetFsyncHook(nil)
	requireQueueInOrder(t, env, c, n, func(i int) string { return fmt.Sprint("first", i) })
}

// TestARingBatchWorkersEndWhenIdle: [GUARD every goroutine has an exit path]. The kept workers exit once they
// have been idle for the pool's idle time, so a server that stops receiving frames returns to its goroutine count.
func TestARingBatchWorkersEndWhenIdle(t *testing.T) {
	node, _ := u63Fresh(t)
	var server *ringServer
	env := u66ServeWith(t, node, captureRingServer(&server), withBatchWorkerIdle(50*time.Millisecond))
	c := env.login(t)
	before := u66SettledGoroutines(0)
	if reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(ringBatchPushes(t, env, "idle", 16)...)}), 16); reply.Outcome != "ok" {
		t.Fatalf("outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	if server.batchWorkers.started.Load() == 0 {
		t.Fatal("the frame started no workers")
	}
	if after := u66SettledGoroutines(before); after > before {
		buf := make([]byte, 1<<20)
		t.Fatalf("goroutines: %d after the idle time, %d before\n%s", after, before, buf[:runtime.Stack(buf, true)])
	}
}
