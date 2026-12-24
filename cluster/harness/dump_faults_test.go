package harness_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// dumpFaultDocs is how many documents the writer renames while the dump sessions read.
const dumpFaultDocs = 12

// dumpWrite is one rename the writer sent: its value, when it was sent and, once the cluster
// acknowledged it, when; a zero ack is a write refused or unanswered, whose outcome is unknown.
type dumpWrite struct {
	value      string
	begin, ack time.Time
}

// dumpOracle is every write of each document, in the order the one writer sent them.
type dumpOracle struct {
	mu     sync.Mutex
	writes map[string][]dumpWrite
}

func (o *dumpOracle) begin(id, value string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.writes[id] = append(o.writes[id], dumpWrite{value: value, begin: time.Now()})
	return len(o.writes[id]) - 1
}

func (o *dumpOracle) acked(id string, i int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.writes[id][i].ack = time.Now()
}

// allowed reports whether value may be what a snapshot opened between openStart and openEnd
// holds for id: the last write acknowledged before the open began, any later write sent before
// the open ended, or a write whose outcome is unknown sent before the open ended (it may have been
// applied late). The one writer is acknowledged in order, so "last" is well defined.
func (o *dumpOracle) allowed(id, value string, openStart, openEnd time.Time) (bool, []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	writes := o.writes[id]
	last := -1
	for i, w := range writes {
		if !w.ack.IsZero() && w.ack.Before(openStart) {
			last = i
		}
	}
	var candidates []string
	for i, w := range writes {
		if w.begin.Before(openEnd) && (i >= last || w.ack.IsZero()) {
			candidates = append(candidates, w.value)
		}
	}
	return slices.Contains(candidates, value), candidates
}

// dumpFaultClient is the calls of one dump session at one node, none of which fails the test on a
// refusal: under faults a refusal is an answer, and the session judges it.
type dumpFaultClient struct {
	handler transport.RequestHandler
	ctx     context.Context
	header  wire.RingAdminReply
}

func (d *dumpFaultClient) send(op transport.Opcode, payload []byte) (wire.RingReply, wire.RingAdminReply, *wire.RingError, error) {
	frame, err := d.handler(d.ctx, transport.NewFrameWithID(op, [16]byte{0xD5, 0xFA}, payload))
	if err != nil {
		return wire.RingReply{}, wire.RingAdminReply{}, nil, err
	}
	if frame.Opcode == transport.OpError {
		refusal, err := wire.DecodeRingError(frame.Payload)
		return wire.RingReply{}, wire.RingAdminReply{}, &refusal, err
	}
	if op == transport.OpRingAdmin {
		reply, err := wire.DecodeRingAdminReply(frame.Payload)
		return wire.RingReply{}, reply, nil, err
	}
	reply, err := wire.DecodeRingReply(frame.Payload)
	return reply, wire.RingAdminReply{}, nil, err
}

func (d *dumpFaultClient) admin(request wire.RingAdminRequest) (wire.RingAdminReply, *wire.RingError, error) {
	payload, err := wire.EncodeRingAdmin(request)
	if err != nil {
		return wire.RingAdminReply{}, nil, err
	}
	_, reply, refusal, err := d.send(transport.OpRingAdmin, payload)
	return reply, refusal, err
}

// list is every document this node's entry answers through snapshot, as id to name.
func (d *dumpFaultClient) list(snapshot []byte) (map[string]string, *wire.RingError, error) {
	limit := int32(1000)
	req := wire.RingListRequest{Database: proofDB, Bucket: ledgerBucket, Limit: &limit}
	copy(req.Options.Snapshot[:], snapshot)
	payload, err := wire.EncodeRingList(req)
	if err != nil {
		return nil, nil, err
	}
	reply, _, refusal, err := d.send(transport.OpRingList, payload)
	if refusal != nil || err != nil {
		return nil, refusal, err
	}
	entries, err := cluster.DecodeEntries(reply.Entries)
	if err != nil {
		return nil, nil, err
	}
	docs := map[string]string{}
	for _, entry := range entries {
		docs[snapshotText(entry.Body, "_id_")] = snapshotText(entry.Body, "name")
	}
	return docs, nil, nil
}

// get is document id's name through snapshot; found is false for an absent document.
func (d *dumpFaultClient) get(id string, snapshot []byte) (string, bool, *wire.RingError, error) {
	encID, err := store.EncodeComponent(id)
	if err != nil {
		return "", false, nil, err
	}
	read := &wire.RingRead{Class: wire.RingClassGet, BucketID: d.header.BucketID, DeclVersion: d.header.DeclVersion, SchemaVersionSeen: d.header.SchemaVersionSeen, EncID: encID}
	copy(read.Options.Snapshot[:], snapshot)
	payload, err := wire.EncodeRingKeyed(wire.RingKeyedRequest{Read: read})
	if err != nil {
		return "", false, nil, err
	}
	reply, _, refusal, err := d.send(transport.OpRingKeyed, payload)
	if refusal != nil || err != nil {
		return "", false, refusal, err
	}
	if reply.Found == nil || !*reply.Found || len(reply.Elements) != 1 {
		return "", false, nil, nil
	}
	return snapshotText(reply.Elements[0], "name"), true, nil, nil
}

// dumpRefusalAllowed is a refusal a dump call may answer under faults: SNAPSHOT_ENDED, or a
// refusal that says retry (exit status 8). Never INTERNAL, never one that blames the caller.
func dumpRefusalAllowed(refusal *wire.RingError) bool {
	return refusal.Code == cluster.CodeSnapshotEnded || refusal.Code.Exit() == 8
}

// dumpFaultSession is one dump session's bookkeeping, for the checks and their messages.
type dumpFaultSession struct {
	t                  *testing.T
	seed               int64
	n                  int
	openStart, openEnd time.Time
	oracle             *dumpOracle
}

// refused reports whether a call gave no answer to check, and fails the test when it gave one a
// dump call must never give.
func (s *dumpFaultSession) refused(what string, refusal *wire.RingError, err error) bool {
	s.t.Helper()
	if err != nil {
		s.t.Errorf("seed %d session %d: %s failed: %v", s.seed, s.n, what, err)
		return true
	}
	if refusal == nil {
		return false
	}
	if !dumpRefusalAllowed(refusal) {
		s.t.Errorf("seed %d session %d: %s answered %s: %s; want an answer, SNAPSHOT_ENDED or a retryable refusal", s.seed, s.n, what, refusal.Code, refusal.Message)
	}
	return true
}

func (s *dumpFaultSession) check(what, id, value string) {
	s.t.Helper()
	if ok, candidates := s.oracle.allowed(id, value, s.openStart, s.openEnd); !ok {
		s.t.Errorf("seed %d session %d: %s of %s is %q, and a snapshot opened between %s and %s holds one of %v",
			s.seed, s.n, what, id, value, s.openStart.Format("15:04:05.000"), s.openEnd.Format("15:04:05.000"), candidates)
	}
}

// TestDumpSessionUnderRandomFaults: three nodes at RF 2 on the default timings (P0: a member down for
// several steps is committed down, never dead), one writer renaming documents, and a seeded schedule that
// kills, restarts and partitions nodes while a reader opens a dump session at a running node, lists
// through it at every running node, gets every document through it and closes it, back to back through
// each step. Every pinned answer must be one an oracle of acknowledged writes allows at that session's
// open, or SNAPSHOT_ENDED, or a retryable refusal; never INTERNAL. After the schedule and a settle, no
// node holds a pin. Replay a seed with HOARDDB_HARNESS_SEED=<n>; HOARDDB_HARNESS_SEEDS=<n> walks n fresh
// seeds.
func TestDumpSessionUnderRandomFaults(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_FAULT") != "1" {
		t.Skip("set HOARDDB_HARNESS_FAULT=1 to run the seeded fault schedules")
	}
	steps := scheduleStepsToRun(t)
	for _, seed := range seedsToRun(t) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runDumpFaultSchedule(t, seed, steps)
		})
	}
}

func runDumpFaultSchedule(t *testing.T, seed int64, steps int) {
	began := time.Now()
	t.Logf("dump fault schedule seed=%d steps=%d", seed, steps)
	idle := wire.DumpPinOptions{Idle: 3 * time.Second}
	opts := withLogPass(harness.Options{Timings: harness.P0, JoinerActivation: true,
		DumpPins: map[string]wire.DumpPinOptions{"n1": idle, "n2": idle, "n3": idle}})
	c := ledgerSetupN(t, 3, 2, opts)
	oracle := &dumpOracle{writes: map[string][]dumpWrite{}}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	for i := range dumpFaultDocs {
		id := fmt.Sprintf("f%d", i)
		at := oracle.begin(id, "init")
		if err := ledgerRetrySetup(c, func() error {
			_, err := leader.Insert(proofCtx(t), proofDB, ledgerBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "init"}})
			return err
		}); err != nil {
			t.Fatalf("inserting %s: %v", id, err)
		}
		oracle.acked(id, at)
	}

	// nodes is the running members the writer sends to, published by this goroutine after each
	// fault: the writer never asks the harness, whose Node fails the test from a goroutine that is
	// not the test's when the node was just killed. A write sent to a node killed since is refused,
	// an unknown outcome the oracle allows.
	var nodes atomic.Pointer[[]*wire.Node]
	publish := func() {
		var running []*wire.Node
		for _, id := range c.Running() {
			running = append(running, c.Node(id))
		}
		nodes.Store(&running)
	}
	publish()
	writerCtx, stopWriter := context.WithCancel(context.Background())
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		rng := rand.New(rand.NewSource(seed + 1))
		for k := 0; writerCtx.Err() == nil; k++ {
			running := *nodes.Load()
			node := running[rng.Intn(len(running))]
			id := fmt.Sprintf("f%d", rng.Intn(dumpFaultDocs))
			value := fmt.Sprintf("v%d", k)
			at := oracle.begin(id, value)
			ctx, cancel := context.WithTimeout(writerCtx, 5*time.Second)
			_, err := node.Update(ctx, wire.UpdateRequest{Database: proofDB, Bucket: ledgerBucket, ID: id, Set: bson.D{{Key: "name", Value: value}}})
			cancel()
			if err == nil {
				oracle.acked(id, at)
			}
			// sleep-lint:allow paces the writer so the sessions read between its writes
			time.Sleep(20 * time.Millisecond)
		}
	}()
	defer func() {
		stopWriter()
		writer.Wait()
	}()

	rng := rand.New(rand.NewSource(seed))
	killed := ""
	killedAt, partitionedAt := 0, 0
	partitioned := false
	sessions, opened := 0, 0
	hold := 2 * harness.P0.Detection()
	for step := range steps {
		stepBegan := time.Now()
		switch draw := rng.Intn(5); {
		case step == 0:
			t.Logf("step %d: no fault before the first session", step)
		case killed != "" && (draw == 1 || step-killedAt >= 2):
			t.Logf("step %d: restart %s", step, killed)
			c.Restart(killed)
			killed = ""
		case draw == 0 && killed == "" && !partitioned:
			killed, killedAt = c.IDs()[rng.Intn(3)], step
			t.Logf("step %d: kill %s", step, killed)
			c.Kill(killed)
		case draw == 2 && killed == "" && !partitioned:
			cut := c.IDs()[rng.Intn(3)]
			var rest []string
			for _, id := range c.IDs() {
				if id != cut {
					rest = append(rest, id)
				}
			}
			t.Logf("step %d: partition %s from %v", step, cut, rest)
			c.Partition([]string{cut}, rest)
			partitioned, partitionedAt = true, step
		case partitioned && (draw == 3 || step-partitionedAt >= 2):
			t.Logf("step %d: heal", step)
			c.Heal()
			partitioned = false
		default:
			t.Logf("step %d: no fault", step)
		}
		publish()
		// Each fault is held for twice the detection time, as the harness's schedules hold theirs,
		// and sessions run back to back through the hold, so they open and read across the commit
		// down, the epoch move and the take-over that follow it.
		for first := true; first || time.Now().Before(stepBegan.Add(hold)); first = false {
			sessions++
			if runDumpFaultSession(t, c, rng, oracle, seed, sessions) {
				opened++
			}
		}
	}
	c.Heal()
	if killed != "" {
		c.Restart(killed)
	}
	stopWriter()
	writer.Wait()
	c.AwaitLeases(60 * time.Second)
	c.Await("every node to hold no dump snapshot", 60*time.Second, func() bool {
		for _, id := range c.IDs() {
			if dumpPinOpenCount(c, id) != 0 {
				return false
			}
		}
		return true
	})
	t.Logf("seed %d: %d sessions, %d opened, took %s", seed, sessions, opened, time.Since(began).Round(time.Second))
	if opened == 0 {
		t.Errorf("PRECONDITION NOT REACHED: seed %d opened none of its %d sessions, so it checked no pinned read", seed, sessions)
	}
}

// runDumpFaultSession opens one session at a running node, reads through it and closes it. It
// reports whether the session opened.
func runDumpFaultSession(t *testing.T, c *harness.Cluster, rng *rand.Rand, oracle *dumpOracle, seed int64, n int) bool {
	t.Helper()
	clients := map[string]*dumpFaultClient{}
	for _, id := range c.Running() {
		handler, err := wire.NewRingHandler(c.Node(id), batchNext, batchAllowAll{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(dumpPinUserCtx(t, "ada"), 10*time.Second)
		defer cancel()
		client := &dumpFaultClient{handler: handler, ctx: ctx}
		header, refusal, err := client.admin(wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: proofDB, Bucket: ledgerBucket})
		if err != nil || refusal != nil {
			continue
		}
		client.header = header
		clients[id] = client
	}
	if len(clients) == 0 {
		return false
	}
	ids := make([]string, 0, len(clients))
	for id := range clients {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	entry := clients[ids[rng.Intn(len(ids))]]
	session := &dumpFaultSession{t: t, seed: seed, n: n, oracle: oracle, openStart: time.Now()}
	opened, refusal, err := entry.admin(wire.RingAdminRequest{Cmd: wire.AdminDumpOpen})
	session.openEnd = time.Now()
	if session.refused("dump_open", refusal, err) {
		if refusal != nil {
			t.Logf("session %d: dump_open refused %s: %.120s", n, refusal.Code, refusal.Message)
		}
		return false
	}
	defer func() {
		_, refusal, err := entry.admin(wire.RingAdminRequest{Cmd: wire.AdminDumpClose, Snapshot: opened.Snapshot})
		session.refused("dump_close", refusal, err)
	}()
	seen := map[string]bool{}
	whole := true
	for _, id := range ids {
		docs, refusal, err := clients[id].list(opened.Snapshot)
		if session.refused("the pinned list at "+id, refusal, err) {
			whole = false
			continue
		}
		for doc, name := range docs {
			if seen[doc] {
				t.Errorf("seed %d session %d: %s is listed by two nodes", seed, n, doc)
			}
			seen[doc] = true
			session.check("the pinned list at "+id, doc, name)
		}
	}
	if whole && len(ids) == 3 && len(seen) != dumpFaultDocs {
		t.Errorf("seed %d session %d: every node's pinned list answered, and together they hold %d documents, want %d", seed, n, len(seen), dumpFaultDocs)
	}
	for i := range dumpFaultDocs {
		doc := fmt.Sprintf("f%d", i)
		name, found, refusal, err := entry.get(doc, opened.Snapshot)
		if session.refused("the pinned get of "+doc, refusal, err) {
			continue
		}
		if !found {
			t.Errorf("seed %d session %d: the pinned get of %s found nothing; every document exists before the first session", seed, n, doc)
			continue
		}
		session.check("the pinned get", doc, name)
	}
	return true
}
