package wire

import (
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bpOpenWrapped opens a cluster node on dir, as s0OpenClusterNode does, whose owner write path logs through
// a failLog (ClusterOptions.WrapLog, the seam the cluster harness uses for its faulty disk), so a test can
// fail the flush of a real node's writes without touching the log on disk.
func bpOpenWrapped(t *testing.T, dir string) (*Node, *failLog) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &failLog{}
	var wrapOnce sync.Once
	opts := &ClusterOptions{Listener: listener, InsecureTestOnly: true, RaftLogger: hclog.NewNullLogger(),
		WrapLog: func(log Log) Log {
			// The node hands every caller its one *storage.WAL; the wrapper is built on the first call.
			wrapOnce.Do(func() { wrapped.WAL = log.(*storage.WAL) })
			return wrapped
		}}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir, NodeID: "s0", Cluster: opts}))
	if err != nil {
		t.Fatalf("opening the cluster node in %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node, wrapped
}

// bpBox creates database app (RF 1) with the u66 fixture's bucket Box and its document b1 on a cluster
// node, retrying the insert until the node serves the pair.
func bpBox(t *testing.T, node *Node) uint64 {
	t.Helper()
	ctx := context.Background()
	dbID, err := node.CreateDatabaseRF(ctx, u30iDB, 1)
	if err != nil {
		t.Fatalf("CreateDatabaseRF: %v", err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "Box", Field{Name: "Name", Type: "string"},
		Field{Name: "Queue", Type: "fifoStore"}, Field{Name: "Stack", Type: "lifoStore"},
		Field{Name: "Ranked", Type: "heapStore"}, Field{Name: "Table", Type: "hashStore"},
		Field{Name: "Tree", Type: "btreeStore"}, Field{Name: "Files", Type: "blobStore"}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	bug0760Retry(t, "inserting b1", func() error {
		_, err := node.Insert(ctx, u30iDB, "Box", bson.D{{Key: "_id_", Value: "b1"}, {Key: "Name", Value: "one"}})
		return err
	})
	return dbID
}

// bpDumpPrefix is the node store's keys under prefix and their values.
func bpDumpPrefix(t *testing.T, kv storage.KV, prefix []byte) map[string]string {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: keyRangeEnd(prefix)})
	defer iter.Close()
	dump := map[string]string{}
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		stored, err := iter.Value()
		if err != nil {
			t.Fatalf("reading key %x: %v", iter.Key(), err)
		}
		dump[string(iter.Key())] = string(stored)
	}
	return dump
}

// bpAwaitSequence waits until the log holds sequence at least want, and reports whether it got there.
func bpAwaitSequence(wal *storage.WAL, want uint64, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for wal.LastSequence() < want {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// bpAwaitReconciled waits until the node's seeding driver has reconciled the committed state and no
// reconcile pass is running. A pass takes each pair's lock through PairSet.With, which waits for the pair's
// pending writes to drain, and a pair with a drain waiter admits no new append (Pipeline.WaitTurn). A pass
// that arrives while a test holds a flush would therefore stop the frame's appends until the flush is let go;
// a freshly opened node runs its passes in its first seconds, so a test that holds a flush starts after them.
func bpAwaitReconciled(t *testing.T, node *Node) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		parts := node.cl.seeding.Load()
		seq := uint64(node.raft.StateSeq())
		parts.mu.Lock()
		caughtUp := parts.started && parts.lastSeq >= seq && !parts.repassAsked
		parts.mu.Unlock()
		if caughtUp {
			// A pass holds the pass lock while it runs; taking it once waits out one that is under way.
			parts.recon.pass.Lock()
			parts.recon.pass.Unlock() //nolint:staticcheck // SA2001: taking the lock is the point, it waits out a pass in flight
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the node's seeding driver did not reconcile state_seq %d within 10 s", seq)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// bpUnknownOutcome reports whether a batch answer is the wire form of the unknown outcome: no reply, and the
// refusal is the uncoded error the writer gives a write whose flush failed (UNAVAILABLE on the wire, saying
// whether it was written is not known), never a "not applied" or "not attempted" answer.
func bpUnknownOutcome(answer RingAnswer) bool {
	return answer.Reply == nil && answer.Error != nil && answer.Error.Code == cluster.CodeUnavailable &&
		strings.Contains(answer.Error.Message, "is not known") && !strings.Contains(answer.Error.Message, "not applied")
}

// TestARingBatchWhoseSharedFlushFailsAppliesNothingAndReplaysTheLog: [FAIL-FIRST on the base, whose serial
// loop never has a frame's writes of one document appended together behind one flush]. A frame carries three
// pushes to one document, a pop, and a fourth push. The three pushes are appended one behind the other while
// their shared flush is held; the flush then fails and poisons the log, as a failed fsync does (the failLog
// wrapper stands in for the poison: every later append fails). Each of the three answers the unknown outcome;
// no answer of the frame is applied, the pop (which waits for the three to answer) returns nothing it saw on
// pending state, and the push behind it is not applied on a store that lacks the three; the pair's data in
// the store is what it was before the frame.
// After the restart, which is the recovery a failed flush asks for, the queue is the serial application, in
// request order, of exactly the operations the log holds (every unknown outcome, and no refused operation).
func TestARingBatchWhoseSharedFlushFailsAppliesNothingAndReplaysTheLog(t *testing.T) {
	dir := t.TempDir()
	node, wrapped := bpOpenWrapped(t, dir)
	dbID := bpBox(t, node)
	env := u66Serve(t, node)
	c := env.login(t)
	bpAwaitReconciled(t, node)

	type step struct {
		pop   bool
		label string
	}
	steps := []step{{label: "a"}, {label: "b"}, {label: "c"}, {pop: true}, {label: "d"}}
	const pushedTogether = 3
	var requests []RingKeyedRequest
	for _, s := range steps {
		if s.pop {
			requests = append(requests, env.verb(t, "b1", "Queue", cluster.VerbPop, nil))
			continue
		}
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, s.label)) })
		requests = append(requests, env.verb(t, "b1", "Queue", cluster.VerbPush, arg))
	}

	pairPrefix := storage.PairPrefix(bug0760Slot(t, u30iDB), dbID)
	before := bpDumpPrefix(t, node.kv, pairPrefix)
	base := node.wal.LastSequence()
	// What the real log reports durable stays at the base: a background flush of the real file must not prove
	// the writes whose flush this test fails, as a poisoned log would not.
	wrapped.syncedFloor.Store(&base)
	gate := make(chan struct{})
	var gateOnce sync.Once
	fail := func() { gateOnce.Do(func() { close(gate) }) }
	t.Cleanup(fail)
	errFlush := errors.New("the flush failed")
	override := func(uint64) (bool, error) {
		<-gate
		// A failed flush poisons the log: every later append fails until the restart (storage.WAL.waitForSync).
		wrapped.failing.Store(true)
		return true, errFlush
	}
	wrapped.syncOverride.Store(&override)

	payload, err := EncodeRingBatch(RingBatchRequest{Ops: ringBatchOpsOf(requests...)})
	if err != nil {
		t.Fatal(err)
	}
	id := u66ID()
	c.write(transport.OpRingBatch, id, payload)
	reached := bpAwaitSequence(node.wal, base+pushedTogether, 3*time.Second)
	fail()
	reply := ringBatchReply(t, c.read(), len(steps))
	if !reached {
		t.Fatalf("SCENARIO NOT REACHED: the frame's %d pushes to one document were not appended together behind the held flush (log at %d, want %d); answers %+v",
			pushedTogether, node.wal.LastSequence(), base+pushedTogether, reply.Answers)
	}
	for i, answer := range reply.Answers {
		t.Logf("answer %d: reply %+v error %+v", i, answer.Reply, answer.Error)
		if answer.Reply != nil {
			t.Fatalf("operation %d was answered %+v although no write of the frame was ever durable", i, answer.Reply)
		}
		if i < pushedTogether && !bpUnknownOutcome(answer) {
			t.Fatalf("push %d covered by the failed flush = %+v, want the unknown outcome", i, answer.Error)
		}
	}
	if after := bpDumpPrefix(t, node.kv, pairPrefix); !maps.Equal(after, before) {
		t.Fatalf("the pair's data changed after a frame none of whose writes was durable: %d keys before, %d after", len(before), len(after))
	}

	// The serial state of what the log holds: every operation answered the unknown outcome was appended (the
	// real file was never failed, and the close syncs it); a refused one was not.
	var want []string
	for i, s := range steps {
		if !bpUnknownOutcome(reply.Answers[i]) {
			continue
		}
		if s.pop {
			if len(want) > 0 {
				want = want[1:]
			}
			continue
		}
		want = append(want, s.label)
	}
	wrapped.syncOverride.Store(nil)
	wrapped.failing.Store(false)
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
	reopened := s0OpenClusterNode(t, dir, nil)
	if got := bug0760Queue(t, reopened, u30iDB); !slices.Equal(got, want) {
		t.Fatalf("after the restart the queue is %v, want %v: the serial state, in request order, of what the log holds", got, want)
	}
}

// bpCopyDir copies the files under src to dst as they are at this moment: what a killed process leaves on
// disk, with every byte it wrote, synced or not, still there.
func bpCopyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copying %s to %s: %v", src, dst, err)
	}
}

// TestARingBatchKilledMidFrameReopensWithAPrefixInRequestOrder: [FAIL-FIRST on the base, whose serial loop
// never has a frame's later writes appended while an earlier one waits for its flush]. A frame of eight pushes
// to one document: the first flush completes and the next is held, so the frame has every push appended and
// only those of the first flush durable, and no answer has reached the client (a RING_BATCH answers as one
// frame). The node's directory is copied at that moment, which is what a kill leaves, and a node is opened on
// the copy. Its queue must hold at least every push the completed flush made durable (each one the node would
// have acknowledged), nothing half-applied or doubled, and the pushes in request order with no gap.
func TestARingBatchKilledMidFrameReopensWithAPrefixInRequestOrder(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	bpBox(t, node)
	env := u66Serve(t, node)
	c := env.login(t)
	bpAwaitReconciled(t, node)
	const n = 8
	labels := make([]string, n)
	var requests []RingKeyedRequest
	for i := range n {
		labels[i] = string(rune('a' + i))
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, labels[i])) })
		requests = append(requests, env.verb(t, "b1", "Queue", cluster.VerbPush, arg))
	}

	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(letGo)
	var flushes atomic.Int64
	node.wal.SetFsyncHook(func() {
		if flushes.Add(1) > 1 {
			<-release
		}
	})
	t.Cleanup(func() { node.wal.SetFsyncHook(nil) })

	base := node.wal.LastSequence()
	payload, err := EncodeRingBatch(RingBatchRequest{Ops: ringBatchOpsOf(requests...)})
	if err != nil {
		t.Fatal(err)
	}
	c.write(transport.OpRingBatch, u66ID(), payload)
	reached := bpAwaitSequence(node.wal, base+n, 3*time.Second)
	// The second flush is held only once the first has returned, so the first flush's writes are durable.
	deadline := time.Now().Add(3 * time.Second)
	for flushes.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	crashDir := t.TempDir()
	appendedAtKill, flushesAtKill := node.wal.LastSequence()-base, flushes.Load()
	if reached && flushesAtKill >= 2 {
		bpCopyDir(t, dir, crashDir)
	}
	letGo()
	reply := ringBatchReply(t, c.read(), n)
	node.wal.SetFsyncHook(nil)
	if !reached || flushesAtKill < 2 {
		t.Fatalf("SCENARIO NOT REACHED: while the second flush was held the log held %d of the frame's %d pushes (%d flushes started); answers %+v",
			appendedAtKill, n, flushesAtKill, reply.Answers)
	}
	if reply.Outcome != "ok" {
		t.Fatalf("the live node answered %q once the flush was released: %+v", reply.Outcome, reply.Answers)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the live node: %v", err)
	}

	crashed := s0OpenClusterNode(t, crashDir, nil)
	got := bug0760Queue(t, crashed, u30iDB)
	t.Logf("after the kill the queue holds %v of %v", got, labels)
	if len(got) < 1 || len(got) > n || !slices.Equal(got, labels[:len(got)]) {
		t.Fatalf("after the kill the queue is %v, want a non-empty prefix of %v: a durable push was lost, or the pushes were doubled, half-applied or reordered", got, labels)
	}
}
