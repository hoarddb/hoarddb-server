package wire

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestARingBatchSharesFlushesWithinOneDocument: [FAIL-FIRST: the serial loop takes one flush per write]. The
// writes a frame carries for one document are appended one behind the other and share flushes instead of each
// waiting for its own, and they still apply in request order.
func TestARingBatchSharesFlushesWithinOneDocument(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	const n = 12
	var requests []RingKeyedRequest
	for i := range n {
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, fmt.Sprint("item", i))) })
		requests = append(requests, env.verb(t, "b1", "Queue", cluster.VerbPush, arg))
	}
	var flushes atomic.Int64
	env.node.wal.SetFsyncHook(func() {
		flushes.Add(1)
		time.Sleep(50 * time.Millisecond)
	})
	t.Cleanup(func() { env.node.wal.SetFsyncHook(nil) })
	reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(requests...)}), n)
	if reply.Outcome != "ok" {
		t.Fatalf("outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	t.Logf("%d writes to one document took %d flushes", n, flushes.Load())
	// One after another they take n flushes; appended behind each other, the first flush covers one and the
	// next covers the rest that queued during it.
	if got := flushes.Load(); got > 3 {
		t.Fatalf("%d writes to one document took %d flushes, want at most 3 (one per write is %d)", n, got, n)
	}
	env.node.wal.SetFsyncHook(nil)
	requireQueueInOrder(t, env, c, n, func(i int) string { return fmt.Sprint("item", i) })
}

// TestARingBatchRefusalInsideAGroupStopsNothingAndKeepsOrder: [GUARD: a refused operation does not stop the
// others]. The middle write of a group names a store field the bucket does not declare: it is refused with
// nothing written, and the writes before and after it apply in request order, sharing flushes.
func TestARingBatchRefusalInsideAGroupStopsNothingAndKeepsOrder(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	const n = 9
	const refused = 4
	var requests []RingKeyedRequest
	var want []string
	for i := range n {
		name := fmt.Sprint("item", i)
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, name)) })
		request := env.verb(t, "b1", "Queue", cluster.VerbPush, arg)
		if i == refused {
			request.Op.Fields[0].FieldID = 0x7ff0 // declared by no bucket of the fixture
		} else {
			want = append(want, name)
		}
		requests = append(requests, request)
	}
	env.node.wal.SetFsyncHook(func() { time.Sleep(20 * time.Millisecond) })
	t.Cleanup(func() { env.node.wal.SetFsyncHook(nil) })
	reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(requests...)}), n)
	env.node.wal.SetFsyncHook(nil)
	if reply.Outcome != "partial" {
		t.Fatalf("outcome %q, want partial: %+v", reply.Outcome, reply.Answers)
	}
	for i, answer := range reply.Answers {
		switch {
		case i == refused && answer.Error == nil:
			t.Fatalf("answer %d = %+v, want a refusal for the undeclared field", i, answer)
		case i != refused && (answer.Reply == nil || answer.Reply.WriteOutcome != "applied"):
			t.Fatalf("answer %d = %+v, want applied", i, answer)
		}
	}
	requireQueueInOrder(t, env, c, len(want), func(i int) string { return want[i] })
}

// requireQueueInOrder pops count elements of b1's Queue in one frame and requires them to be name(0) onward.
func requireQueueInOrder(t *testing.T, env *u66Env, c *u66Conn, count int, name func(int) string) {
	t.Helper()
	pops := make([]RingKeyedRequest, count)
	for i := range pops {
		pops[i] = env.verb(t, "b1", "Queue", cluster.VerbPop, nil)
	}
	popped := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(pops...)}), count)
	for i := range count {
		got := popped.Answers[i].Reply
		if got == nil || got.Found == nil || !*got.Found || len(got.Elements) != 1 || string(got.Elements[0]) != string(u66Item(t, name(i))) {
			t.Fatalf("pop %d = %+v, want %s: the frame's writes were not applied in request order", i, popped.Answers[i], name(i))
		}
	}
}

// TestARingBatchOf255PairsTakesSixteenFlushes: [FAIL-FIRST: the frame works on 16 pairs at a time, so 255
// pairs take about 32 flushes]. A frame that spans more pairs than one wave of workers covers costs about two
// flushes per wave, so the waves the frame needs set what a large batch pays for its log. Working on 32 pairs
// at a time halves the flushes of the same frame; 16 pairs at a time takes about 32 for 255 pairs.
func TestARingBatchOf255PairsTakesSixteenFlushes(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	const pairs = 255 // the most one frame carries
	ids := ringBatchDistinctPairIDs(t, env, pairs)
	requests := make([]RingKeyedRequest, len(ids))
	for i, id := range ids {
		requests[i] = env.doc(t, cluster.OpUpsert, id, "x")
	}
	var flushes atomic.Int64
	env.node.wal.SetFsyncHook(func() {
		flushes.Add(1)
		time.Sleep(20 * time.Millisecond)
	})
	t.Cleanup(func() { env.node.wal.SetFsyncHook(nil) })
	reply := ringBatchReply(t, c.batch(RingBatchRequest{Ops: ringBatchOpsOf(requests...)}), len(ids))
	if reply.Outcome != "ok" {
		t.Fatalf("outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	got := flushes.Load()
	t.Logf("%d writes on %d pairs took %d flushes", len(ids), len(ids), got)
	// 255 pairs in waves of 32 take about 16 flushes; in waves of 16 they take about 32. 20 leaves room
	// for a wave that the host spread over two flushes and still fails a 16-pair bound.
	if got > 20 {
		t.Fatalf("%d writes on %d pairs took %d flushes, want at most 20: the frame works on too few pairs at a time", len(ids), len(ids), got)
	}
}
