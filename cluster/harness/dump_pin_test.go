package harness_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// dumpPinAdminHandler builds a ring handler for node with an allow-all authorizer: these tests
// are about the dump snapshot session's entry and member checks, not the grant table.
func dumpPinAdminHandler(t *testing.T, node *wire.Node) transport.RequestHandler {
	t.Helper()
	handler, err := wire.NewRingHandler(node, batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

// dumpPinUserCtx returns proofCtx carrying the named session identity, so the node's pin user
// matches the session user as it does under auth.
func dumpPinUserCtx(t *testing.T, user string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	sess := &transport.Session{}
	sess.SetIdentity(transport.Identity{Username: user, Grants: []transport.ScopedGrant{{Role: "reader", DB: "*"}}})
	return transport.WithSession(ctx, sess)
}

// dumpPinSend sends one RING_ADMIN request through handler and returns the reply document, or
// the decoded refusal frame as the second result.
func dumpPinSend(t *testing.T, handler transport.RequestHandler, ctx context.Context, request wire.RingAdminRequest) (wire.RingAdminReply, *wire.RingError) {
	t.Helper()
	payload, err := wire.EncodeRingAdmin(request)
	if err != nil {
		t.Fatalf("encoding %s: %v", request.Cmd, err)
	}
	frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0xD0, 0x01}, payload))
	if err != nil {
		t.Fatalf("sending %s: %v", request.Cmd, err)
	}
	if frame.Opcode == transport.OpError {
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			t.Fatalf("decoding the %s refusal: %v", request.Cmd, err)
		}
		return wire.RingAdminReply{}, &refusal
	}
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("%s answered %s %x, want a reply or an error", request.Cmd, frame.Opcode, frame.Payload)
	}
	reply, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil {
		t.Fatalf("decoding the %s reply: %v", request.Cmd, err)
	}
	return reply, nil
}

func dumpPinOpen(t *testing.T, handler transport.RequestHandler, ctx context.Context) (wire.RingAdminReply, *wire.RingError) {
	t.Helper()
	return dumpPinSend(t, handler, ctx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen})
}

func dumpPinKeepalive(t *testing.T, handler transport.RequestHandler, ctx context.Context, snapshot []byte) (wire.RingAdminReply, *wire.RingError) {
	t.Helper()
	return dumpPinSend(t, handler, ctx, wire.RingAdminRequest{Cmd: wire.AdminDumpKeepalive, Snapshot: snapshot})
}

func dumpPinClose(t *testing.T, handler transport.RequestHandler, ctx context.Context, snapshot []byte) (wire.RingAdminReply, *wire.RingError) {
	t.Helper()
	return dumpPinSend(t, handler, ctx, wire.RingAdminRequest{Cmd: wire.AdminDumpClose, Snapshot: snapshot})
}

func dumpPinOpenCount(c *harness.Cluster, id string) int {
	return c.Node(id).DumpSnapshotStats().Open
}

// dumpPinSetup forms a three-voter cluster with an RF 2 database and bucket, with detection off
// so a paused member is not committed down and does not move the epoch during a test.
func dumpPinSetup(t *testing.T, opts harness.Options) (*harness.Cluster, string) {
	t.Helper()
	opts.NoDetection = true
	opts.NoProbes = true
	c := harness.NewCluster(t, 3, opts)
	leader := c.AwaitLeader(10 * time.Second)
	leaderNode := c.Node(leader)
	if _, err := leaderNode.CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the RF=2 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, leaderNode); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	return c, leader
}

// TestDumpPinOpenRefusedBelowVersion8: at cluster version 7, dump_open, dump_keepalive and
// dump_close are refused before any pin work, and no member's ended counter moves: the
// handler's gate is what refuses them, not a peer's re-check.
func TestDumpPinOpenRefusedBelowVersion8(t *testing.T) {
	seven := cluster.StateRange{Min: 7, Max: 7, Writes: 7}
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, StateRanges: map[string]cluster.StateRange{
		"n1": seven, "n2": seven, "n3": seven,
	}})
	leader := c.AwaitLeader(10 * time.Second)
	if got := c.Node(leader).State().ClusterVersion; got != 7 {
		t.Fatalf("PRECONDITION NOT REACHED: the cluster runs version %d, want 7", got)
	}
	if _, err := c.Node(leader).CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the database at level 7: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	handler := dumpPinAdminHandler(t, c.Node(leader))
	beforeEnded := map[string]uint64{}
	for _, id := range c.Running() {
		beforeEnded[id] = dumpPinEndedTotal(c, id)
	}
	id := make([]byte, 16)
	for i := range id {
		id[i] = byte(i + 1)
	}
	calls := []struct {
		name string
		send func() (wire.RingAdminReply, *wire.RingError)
	}{
		{name: "dump_open", send: func() (wire.RingAdminReply, *wire.RingError) { return dumpPinOpen(t, handler, proofCtx(t)) }},
		{name: "dump_keepalive", send: func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinKeepalive(t, handler, proofCtx(t), id)
		}},
		{name: "dump_close", send: func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinClose(t, handler, proofCtx(t), id)
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			_, refusal := tc.send()
			if refusal == nil {
				t.Fatalf("%s at cluster version 7 was answered; want a refusal", tc.name)
			}
			if refusal.Code != cluster.CodeInvalidArgument {
				t.Errorf("%s at version 7 answered %s: %s, want INVALID_ARGUMENT", tc.name, refusal.Code, refusal.Message)
			}
			for _, want := range []string{"needs cluster version 8", "finalize to 8"} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("the %s refusal %q does not name %q", tc.name, refusal.Message, want)
				}
			}
		})
	}
	for _, id := range c.Running() {
		if open := dumpPinOpenCount(c, id); open != 0 {
			t.Errorf("node %s holds %d pins after the refused calls, want 0", id, open)
		}
		if ended := dumpPinEndedTotal(c, id); ended != beforeEnded[id] {
			t.Errorf("node %s ended %d pins across the refused calls, want %d: the handler gate must refuse before opening and closing a pin", id, ended, beforeEnded[id])
		}
	}
}

// TestDumpOpenRefusesUnresolvedDatabaseList: DumpOpen takes resolved database names only; a
// nil list is refused before any pin or snapshot is made.
func TestDumpOpenRefusesUnresolvedDatabaseList(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	_, err := c.Node("n1").DumpOpen(proofCtx(t), "", nil)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("DumpOpen with nil databases returned %v, want an INVALID_ARGUMENT refusal", err)
	}
	if refusal.Code != cluster.CodeInvalidArgument {
		t.Errorf("DumpOpen with nil databases answered %s: %s, want INVALID_ARGUMENT", refusal.Code, refusal.Message)
	}
	for _, want := range []string{"resolved database", "Nothing was opened"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q does not name %q", refusal.Message, want)
		}
	}
	for _, id := range c.Running() {
		if open := dumpPinOpenCount(c, id); open != 0 {
			t.Errorf("after the refused unresolved open node %s holds %d pins, want 0", id, open)
		}
	}
}

// TestFailedOpenLogsEachFailedClose: when the failed-open close fan-out cannot reach a member,
// the entry logs a warning naming that member instead of dropping the error.
func TestFailedOpenLogsEachFailedClose(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{DumpPins: map[string]wire.DumpPinOptions{"n2": {Max: 1}}})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	if _, refusal := dumpPinOpen(t, handler, proofCtx(t)); refusal != nil {
		t.Fatalf("the first dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	c.Pause("n3")
	defer c.Heal()
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	defer slog.SetDefault(previous)
	if _, refusal := dumpPinOpen(t, handler, proofCtx(t)); refusal == nil {
		t.Fatal("the second dump_open with n2 full and n3 partitioned succeeded; want a refusal")
	}
	lines := 0
	aggregates := 0
	for _, line := range strings.Split(logged.String(), "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "member=n3") {
			lines++
		}
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "dump snapshot close did not reach every member") {
			aggregates++
			for _, want := range []string{"failed=1", "targets=3"} {
				if !strings.Contains(line, want) {
					t.Errorf("the failed-open aggregate WARN %q does not name %q", line, want)
				}
			}
		}
	}
	if lines != 1 {
		t.Errorf("closing the failed open logged %d WARN lines naming member n3, want 1:\n%s", lines, logged.String())
	}
	if aggregates != 1 {
		t.Errorf("closing the failed open logged %d aggregate WARN lines, want 1:\n%s", aggregates, logged.String())
	}
}

// TestDumpCloseLogsEachFailedClose: when dump_close cannot reach a member, the entry logs a
// warning naming that member and an aggregate count instead of dropping the error (as
// DumpClose does).
func TestDumpCloseLogsEachFailedClose(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, handler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	c.Pause("n3")
	defer c.Heal()
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	defer slog.SetDefault(previous)
	closed, refusal := dumpPinClose(t, handler, proofCtx(t), opened.Snapshot)
	if refusal != nil {
		t.Fatalf("dump_close with n3 partitioned was refused %s: %s", refusal.Code, refusal.Message)
	}
	if closed.Nodes != 2 {
		t.Errorf("dump_close with n3 partitioned closed %d nodes, want 2", closed.Nodes)
	}
	lines := 0
	aggregates := 0
	for _, line := range strings.Split(logged.String(), "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "member=n3") {
			lines++
		}
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "dump snapshot close did not reach every member") {
			aggregates++
			for _, want := range []string{"failed=1", "targets=3"} {
				if !strings.Contains(line, want) {
					t.Errorf("the dump_close aggregate WARN %q does not name %q", line, want)
				}
			}
		}
	}
	if lines != 1 {
		t.Errorf("dump_close with n3 partitioned logged %d WARN lines naming member n3, want 1:\n%s", lines, logged.String())
	}
	if aggregates != 1 {
		t.Errorf("dump_close with n3 partitioned logged %d aggregate WARN lines, want 1:\n%s", aggregates, logged.String())
	}
}

// dumpPinEndedTotal is all reasons' ended counts on node id.
func dumpPinEndedTotal(c *harness.Cluster, id string) uint64 {
	var total uint64
	for _, count := range c.Node(id).DumpSnapshotStats().Ended {
		total += count
	}
	return total
}

// TestDumpPinTableFullRefusesAndOpensNothing: with dumps_max 1 and one pin on n2, a second
// open is refused naming n2, and no member holds a pin of the second session afterwards.
func TestDumpPinTableFullRefusesAndOpensNothing(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{DumpPins: map[string]wire.DumpPinOptions{"n2": {Max: 1}}})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	first, refusal := dumpPinOpen(t, handler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("the first dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	if len(first.Snapshot) != 16 || first.Nodes != 3 || first.IdleMs <= 0 || first.ExpiresMs <= 0 {
		t.Fatalf("the first dump_open answered snapshot of %d bytes, nodes %d, expires_ms %d, idle_ms %d",
			len(first.Snapshot), first.Nodes, first.ExpiresMs, first.IdleMs)
	}
	for _, id := range c.Running() {
		if open := dumpPinOpenCount(c, id); open != 1 {
			t.Fatalf("after the first open node %s holds %d pins, want 1", id, open)
		}
	}
	_, refusal = dumpPinOpen(t, handler, proofCtx(t))
	if refusal == nil {
		t.Fatal("the second dump_open was answered with n2's table full; want a refusal")
	}
	if refusal.Code != cluster.CodeUnavailable {
		t.Errorf("the second open answered %s: %s, want UNAVAILABLE", refusal.Code, refusal.Message)
	}
	for _, want := range []string{"node n2 already holds 1 dump snapshots (query.dump_snapshots_max)", "no snapshot was opened on any node", "query.dump_snapshot_idle_seconds"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q does not name %q", refusal.Message, want)
		}
	}
	for _, id := range c.Running() {
		if open := dumpPinOpenCount(c, id); open != 1 {
			t.Errorf("after the refused second open node %s holds %d pins, want only the first session's 1", id, open)
		}
	}
	// The first session's pins are untouched: a keepalive through n1 still finds all three.
	reply, refusal := dumpPinKeepalive(t, handler, proofCtx(t), first.Snapshot)
	if refusal != nil {
		t.Fatalf("keepalive of the first session after the refused second open answered %s: %s", refusal.Code, refusal.Message)
	}
	if reply.Nodes != 3 {
		t.Errorf("keepalive of the first session found %d nodes, want 3", reply.Nodes)
	}
}

// TestDumpPinOpenLeavesOutADownMember: a member committed down owns no slot, so it serves no pinned
// read, and an open that waited for it would refuse every dump of a cluster with a dead node. The
// open pins the members that are up, keepalive and close reach the same ones, and the down member's
// return moves the epoch, which ends the pins before it can own a slot again.
func TestDumpPinOpenLeavesOutADownMember(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{JoinerActivation: true})
	leader := c.AwaitLeader(30 * time.Second)
	if _, err := c.Node(leader).CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the RF=2 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, c.Node(leader)); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)

	c.Kill("n3")
	for _, watcher := range []string{"n1", "n2"} {
		h3AwaitMember(t, c, watcher, "n3", cluster.MemberDown, 60*time.Second)
	}
	handler := dumpPinAdminHandler(t, c.Node("n1"))

	// The new owners of n3's slots refuse an open until their take-over ends, so ask again.
	open := func() wire.RingAdminReply {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			reply, refusal := dumpPinOpen(t, handler, proofCtx(t))
			if refusal == nil {
				return reply
			}
			if refusal.Code != cluster.CodeUnavailable || time.Now().After(deadline) {
				t.Fatalf("dump_open with n3 down was refused %s: %s", refusal.Code, refusal.Message)
			}
			// sleep-lint:allow waiting for the survivors to finish taking over n3's slots
			time.Sleep(100 * time.Millisecond)
		}
	}
	first := open()
	if first.Nodes != 2 {
		t.Errorf("dump_open with n3 down pinned %d nodes, want 2", first.Nodes)
	}
	kept, refusal := dumpPinKeepalive(t, handler, proofCtx(t), first.Snapshot)
	if refusal != nil {
		t.Fatalf("dump_keepalive with n3 down was refused %s: %s", refusal.Code, refusal.Message)
	}
	if kept.Nodes != 2 {
		t.Errorf("dump_keepalive with n3 down reached %d nodes, want 2", kept.Nodes)
	}
	closed, refusal := dumpPinClose(t, handler, proofCtx(t), first.Snapshot)
	if refusal != nil {
		t.Fatalf("dump_close with n3 down was refused %s: %s", refusal.Code, refusal.Message)
	}
	if closed.Nodes != 2 {
		t.Errorf("dump_close with n3 down closed %d pins, want 2", closed.Nodes)
	}

	second := open()
	c.Restart("n3")
	h3AwaitMember(t, c, "n1", "n3", cluster.MemberActive, 60*time.Second)
	_, refusal = dumpPinKeepalive(t, handler, proofCtx(t), second.Snapshot)
	if refusal == nil {
		t.Fatal("dump_keepalive after n3 came back succeeded, want SNAPSHOT_ENDED: n3 holds no pin and may own slots")
	}
	if refusal.Code != cluster.CodeSnapshotEnded {
		t.Errorf("dump_keepalive after n3 came back answered %s: %s, want SNAPSHOT_ENDED", refusal.Code, refusal.Message)
	}
}

// TestDumpPinUnreachableMemberNamed: a member that cannot answer is named within 11 s, the pins
// opened elsewhere are closed, and a member whose open lands while its answer is held past the
// timeout is closed too: it holds no pin after the fault heals.
func TestDumpPinUnreachableMemberNamed(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))

	t.Run("partitioned member is named and the other pins are closed", func(t *testing.T) {
		c.Pause("n3")
		defer c.Heal()
		started := time.Now()
		_, refusal := dumpPinOpen(t, handler, proofCtx(t))
		if elapsed := time.Since(started); elapsed > 11*time.Second {
			t.Errorf("dump_open with n3 partitioned took %v, want at most 11 s", elapsed)
		}
		if refusal == nil {
			t.Fatal("dump_open with n3 partitioned succeeded; want a refusal")
		}
		if refusal.Code != cluster.CodeUnavailable {
			t.Errorf("dump_open with n3 partitioned answered %s: %s, want UNAVAILABLE", refusal.Code, refusal.Message)
		}
		for _, want := range []string{"node n3 could not be reached for the request to open a dump snapshot", "a dump without n3's part would look complete and be short", "Run 'nodes' to see whether n3 is up"} {
			if !strings.Contains(refusal.Message, want) {
				t.Errorf("the refusal %q does not name %q", refusal.Message, want)
			}
		}
		if strings.Contains(refusal.Message, "within 10 s") {
			t.Errorf("the refusal %q claims a 10 s timeout for a call that failed at once", refusal.Message)
		}
		for _, id := range []string{"n1", "n2", "n3"} {
			if open := dumpPinOpenCount(c, id); open != 0 {
				t.Errorf("after the failed open node %s holds %d pins, want 0", id, open)
			}
		}
	})

	c.Heal()
	c.AwaitConverged(10 * time.Second)
	// Warm the forward lane to n3 so the next open reaches n3 before its answer is held. The peer
	// network's forward lane may still be in backoff right after the partition heals, so retry.
	var warm wire.RingAdminReply
	warmDeadline := time.Now().Add(20 * time.Second)
	for {
		var refusal *wire.RingError
		warm, refusal = dumpPinOpen(t, handler, proofCtx(t))
		if refusal == nil {
			break
		}
		if refusal.Code != cluster.CodeUnavailable || time.Now().After(warmDeadline) {
			t.Fatalf("warm-up dump_open was refused %s: %s", refusal.Code, refusal.Message)
		}
		// sleep-lint:allow waiting for the peer's forward lane backoff to end after the heal
		time.Sleep(100 * time.Millisecond)
	}
	if _, refusal := dumpPinClose(t, handler, proofCtx(t), warm.Snapshot); refusal != nil {
		t.Fatalf("warm-up dump_close was refused %s: %s", refusal.Code, refusal.Message)
	}
	beforeEnded := c.Node("n3").DumpSnapshotStats().Ended["closed"]

	t.Run("an open whose answer is held past the timeout is closed", func(t *testing.T) {
		c.Stall("n3", true)
		unstalled := false
		unStall := func() {
			if !unstalled {
				unstalled = true
				c.Stall("n3", false)
			}
		}
		defer unStall()
		started := time.Now()
		result := make(chan struct {
			reply   wire.RingAdminReply
			refusal *wire.RingError
		}, 1)
		ctx := proofCtx(t)
		go func() {
			reply, refusal := dumpPinOpen(t, handler, ctx)
			result <- struct {
				reply   wire.RingAdminReply
				refusal *wire.RingError
			}{reply, refusal}
		}()
		c.Await("n3 to open its pin before its answer is held", 5*time.Second, func() bool {
			return dumpPinOpenCount(c, "n3") == 1
		})
		if wait := 10*time.Second + 200*time.Millisecond - time.Since(started); wait > 0 {
			// sleep-lint:allow the 10 s timeout is the code under test; the wait lets it fire before the fault heals
			time.Sleep(wait)
		}
		unStall()
		var got struct {
			reply   wire.RingAdminReply
			refusal *wire.RingError
		}
		select {
		case got = <-result:
		case <-time.After(5 * time.Second):
			t.Fatal("dump_open did not return after the fault healed; want a refusal")
		}
		if elapsed := time.Since(started); elapsed > 11*time.Second {
			t.Errorf("dump_open with n3's answer held took %v, want at most 11 s", elapsed)
		}
		if got.refusal == nil {
			t.Fatalf("dump_open whose answer to n3 was held was answered with %d nodes; want a refusal", got.reply.Nodes)
		}
		if got.refusal.Code != cluster.CodeUnavailable {
			t.Errorf("the held-answer open answered %s: %s, want UNAVAILABLE", got.refusal.Code, got.refusal.Message)
		}
		if !strings.Contains(got.refusal.Message, "node n3 did not answer") || !strings.Contains(got.refusal.Message, "within 10 s") {
			t.Errorf("the refusal %q does not name n3 and the 10 s timeout", got.refusal.Message)
		}
		for _, id := range []string{"n1", "n2"} {
			if open := dumpPinOpenCount(c, id); open != 0 {
				t.Errorf("after the failed open node %s holds %d pins, want 0", id, open)
			}
		}
		c.Await("n3's late pin to be closed after the heal", 10*time.Second, func() bool {
			stats := c.Node("n3").DumpSnapshotStats()
			return stats.Open == 0 && stats.Ended["closed"] > beforeEnded
		})
		if stats := c.Node("n3").DumpSnapshotStats(); stats.Open != 0 || stats.Ended["closed"] <= beforeEnded {
			t.Errorf("after the heal n3 reports open %d and closed-ended %d (was %d): its pin must be closed", stats.Open, stats.Ended["closed"], beforeEnded)
		}
	})
}

// TestDumpKeepaliveUnreachableMemberNamed: a member whose keepalive call fails at once is
// named with the unreachable text and no 10 s claim, and a member whose answer is held past
// the timeout is named with the 10 s text.
func TestDumpKeepaliveUnreachableMemberNamed(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, handler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	t.Run("partitioned member is named at once and the pins remain", func(t *testing.T) {
		c.Pause("n3")
		defer c.Heal()
		started := time.Now()
		_, refusal := dumpPinKeepalive(t, handler, proofCtx(t), opened.Snapshot)
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Errorf("dump_keepalive with n3 partitioned took %v, want an immediate failure", elapsed)
		}
		if refusal == nil {
			t.Fatal("dump_keepalive with n3 partitioned succeeded; want UNAVAILABLE")
		}
		if refusal.Code != cluster.CodeUnavailable {
			t.Errorf("dump_keepalive with n3 partitioned answered %s: %s, want UNAVAILABLE", refusal.Code, refusal.Message)
		}
		for _, want := range []string{"node n3 could not be reached for the request to keep the dump snapshot alive", "node n3 still holds its snapshot", "Run 'nodes' to see whether n3 is up"} {
			if !strings.Contains(refusal.Message, want) {
				t.Errorf("the refusal %q does not name %q", refusal.Message, want)
			}
		}
		if strings.Contains(refusal.Message, "within 10 s") {
			t.Errorf("the refusal %q claims a 10 s timeout for a call that failed at once", refusal.Message)
		}
		for _, id := range []string{"n1", "n2", "n3"} {
			if open := dumpPinOpenCount(c, id); open != 1 {
				t.Errorf("after the failed keepalive node %s holds %d pins, want 1", id, open)
			}
		}
	})
	c.Heal()
	c.AwaitConverged(10 * time.Second)
	// Warm the forward lane to n3 so the next keepalive reaches n3 before its answer is held.
	// The peer network's forward lane may still be in backoff right after the partition heals.
	deadline := time.Now().Add(20 * time.Second)
	for {
		_, refusal := dumpPinKeepalive(t, handler, proofCtx(t), opened.Snapshot)
		if refusal == nil {
			break
		}
		if refusal.Code != cluster.CodeUnavailable || time.Now().After(deadline) {
			t.Fatalf("warm-up dump_keepalive was refused %s: %s", refusal.Code, refusal.Message)
		}
		// sleep-lint:allow waiting for the peer's forward lane backoff to end after the heal
		time.Sleep(100 * time.Millisecond)
	}
	t.Run("an answer held past the timeout names the 10 s limit", func(t *testing.T) {
		c.Stall("n3", true)
		unstalled := false
		unStall := func() {
			if !unstalled {
				unstalled = true
				c.Stall("n3", false)
			}
		}
		defer unStall()
		started := time.Now()
		result := make(chan *wire.RingError, 1)
		go func() {
			_, refusal := dumpPinKeepalive(t, handler, proofCtx(t), opened.Snapshot)
			result <- refusal
		}()
		if wait := 10*time.Second + 200*time.Millisecond - time.Since(started); wait > 0 {
			// sleep-lint:allow the 10 s timeout is the code under test; the wait lets it fire before the fault heals
			time.Sleep(wait)
		}
		unStall()
		var ended *wire.RingError
		select {
		case ended = <-result:
		case <-time.After(5 * time.Second):
			t.Fatal("dump_keepalive did not return after the fault healed; want UNAVAILABLE")
		}
		if elapsed := time.Since(started); elapsed > 11*time.Second {
			t.Errorf("dump_keepalive with n3's answer held took %v, want at most 11 s", elapsed)
		}
		if ended == nil {
			t.Fatal("dump_keepalive with n3's answer held succeeded; want UNAVAILABLE")
		}
		if ended.Code != cluster.CodeUnavailable {
			t.Errorf("the held-answer keepalive answered %s: %s, want UNAVAILABLE", ended.Code, ended.Message)
		}
		if !strings.Contains(ended.Message, "node n3 did not answer") || !strings.Contains(ended.Message, "within 10 s") {
			t.Errorf("the keepalive timeout refusal %q does not name n3 and the 10 s timeout", ended.Message)
		}
		for _, id := range []string{"n1", "n2", "n3"} {
			if open := dumpPinOpenCount(c, id); open != 1 {
				t.Errorf("after the failed keepalive node %s holds %d pins, want 1", id, open)
			}
		}
	})
}

// TestDumpOpenCancelledContextClosesEveryMemberPin: when the request context ends while
// dump_open is waiting for a member, the close fan-out still reaches every member with its own
// dumpPinTimeout, so no member keeps a pin.
func TestDumpOpenCancelledContextClosesEveryMemberPin(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	c.Stall("n3", true)
	unstalled := false
	unStall := func() {
		if !unstalled {
			unstalled = true
			c.Stall("n3", false)
		}
	}
	defer unStall()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	type answer struct {
		reply   wire.RingAdminReply
		refusal *wire.RingError
	}
	result := make(chan answer, 1)
	go func() {
		reply, refusal := dumpPinOpen(t, handler, ctx)
		result <- answer{reply: reply, refusal: refusal}
	}()
	c.Await("every member to open its pin while n3's answer is held", 5*time.Second, func() bool {
		return dumpPinOpenCount(c, "n1") == 1 && dumpPinOpenCount(c, "n2") == 1 && dumpPinOpenCount(c, "n3") == 1
	})
	<-ctx.Done()
	unStall()
	var got answer
	select {
	case got = <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("dump_open did not return after its context ended and the member answered")
	}
	if got.refusal == nil {
		t.Fatal("dump_open with an ended context succeeded; want UNAVAILABLE")
	}
	if got.refusal.Code != cluster.CodeUnavailable {
		t.Errorf("dump_open with an ended context answered %s: %s, want UNAVAILABLE", got.refusal.Code, got.refusal.Message)
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		if open := dumpPinOpenCount(c, id); open != 0 {
			t.Errorf("after an open whose context ended node %s holds %d pins, want 0", id, open)
		}
	}
}

// TestDumpOpenRefusedAtANonDataMember: a witness or an unranked joiner is not in its own target
// set, so dump_open refuses at it before sending anything, names its role, and leaves no pin.
func TestDumpOpenRefusedAtANonDataMember(t *testing.T) {
	joinerSetup := func(t *testing.T) *harness.Cluster {
		t.Helper()
		c := harness.NewCluster(t, 3, harness.Options{Learners: 1, NoDetection: true, NoProbes: true})
		leader := c.AwaitLeader(10 * time.Second)
		if _, err := c.Node(leader).CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
			t.Fatalf("creating the RF=1 database: %v", err)
		}
		c.AwaitConverged(10 * time.Second)
		if _, err := c.Node(leader).CreateBucket(proofCtx(t), proofDB, proofBucket, wire.Field{Name: "name", Type: "string"}); err != nil {
			t.Fatalf("creating the bucket: %v", err)
		}
		c.AwaitLeases(30 * time.Second)
		return c
	}
	cases := []struct {
		name  string
		setup func(*testing.T) *harness.Cluster
		entry string
		want  string
	}{
		{name: "witness", setup: func(t *testing.T) *harness.Cluster {
			c, _ := dumpPinSetup(t, harness.Options{Witnesses: []string{"n3"}})
			return c
		}, entry: "n3", want: "witness"},
		{name: "unranked joiner", setup: joinerSetup, entry: "n3", want: "joiner"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.setup(t)
			handler := dumpPinAdminHandler(t, c.Node(tc.entry))
			_, refusal := dumpPinOpen(t, handler, proofCtx(t))
			if refusal == nil {
				t.Fatalf("dump_open at %s succeeded; want a refusal naming it %s", tc.entry, tc.want)
			}
			if refusal.Code != cluster.CodeInvalidArgument {
				t.Errorf("dump_open at %s answered %s: %s, want INVALID_ARGUMENT", tc.entry, refusal.Code, refusal.Message)
			}
			for _, want := range []string{"node " + tc.entry, tc.want, "data member", "'nodes' lists them"} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("the refusal at %s is %q, want it to name %q", tc.entry, refusal.Message, want)
				}
			}
			for _, id := range c.Running() {
				if open := dumpPinOpenCount(c, id); open != 0 {
					t.Errorf("after the refusal at %s node %s holds %d pins, want 0", tc.entry, id, open)
				}
			}
		})
	}
}

// TestKeepaliveKeepsAnIdlePinAndReportsAnEndedOne: keepalives at idle/5 keep a pin past three
// idle drops; after one member's pin ends at its maximum age, keepalive answers that the pin
// ended, with that member's reason.
func TestKeepaliveKeepsAnIdlePinAndReportsAnEndedOne(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{DumpPins: map[string]wire.DumpPinOptions{
		"n1": {Idle: time.Second, MaxAge: time.Minute},
		"n2": {Idle: time.Second, MaxAge: time.Minute},
		"n3": {Idle: time.Second, MaxAge: 4 * time.Second},
	}})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, handler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	keep := func() (wire.RingAdminReply, *wire.RingError) {
		return dumpPinKeepalive(t, handler, proofCtx(t), opened.Snapshot)
	}
	// Keepalives every 200 ms keep the 1 s idle drop from firing for longer than 3 s.
	for end := time.Now().Add(3300 * time.Millisecond); time.Now().Before(end); {
		reply, refusal := keep()
		if refusal != nil {
			t.Fatalf("keepalive inside the idle window was refused %s: %s", refusal.Code, refusal.Message)
		}
		if reply.Nodes != 3 || reply.ExpiresMs <= 0 {
			t.Fatalf("keepalive answered nodes %d, expires_ms %d; want 3 and a positive remaining age", reply.Nodes, reply.ExpiresMs)
		}
		// sleep-lint:allow the 1 s idle and 4 s max-age bounds are real clocks in this test
		time.Sleep(200 * time.Millisecond)
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		if open := dumpPinOpenCount(c, id); open != 1 {
			t.Fatalf("after 3.3 s of keepalives node %s holds %d pins, want 1", id, open)
		}
	}
	var ended *wire.RingError
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, refusal := keep()
		if refusal != nil {
			ended = refusal
			break
		}
		// sleep-lint:allow waiting for n3's 4 s maximum age to pass
		time.Sleep(200 * time.Millisecond)
	}
	if ended == nil {
		t.Fatal("keepalive kept succeeding past n3's 4 s maximum age; want the pin ended")
	}
	if ended.Code != cluster.CodeSnapshotEnded {
		t.Errorf("keepalive after n3's pin ended answered %s: %s, want SNAPSHOT_ENDED", ended.Code, ended.Message)
	}
	for _, want := range []string{"is no longer held by node n3", "maximum age", "query.dump_snapshot_max_age_seconds"} {
		if !strings.Contains(ended.Message, want) {
			t.Errorf("the keepalive refusal %q does not name %q", ended.Message, want)
		}
	}
	if open := dumpPinOpenCount(c, "n3"); open != 0 {
		t.Errorf("n3 holds %d pins after its maximum age, want 0", open)
	}
	if open := dumpPinOpenCount(c, "n1"); open != 1 {
		t.Errorf("n1 holds %d pins after a keepalive reported n3 ended, want its own 1", open)
	}
	if _, refusal := dumpPinClose(t, handler, proofCtx(t), opened.Snapshot); refusal != nil {
		t.Errorf("closing the session after the ended keepalive was refused %s: %s", refusal.Code, refusal.Message)
	}
}

// TestKeepaliveAndCloseNeedTheEntrysOwnPin: a member that has no pin for the session (it
// restarted) refuses keepalive and close and sends no DUMP_PIN, so the other members keep
// their pins.
func TestKeepaliveAndCloseNeedTheEntrysOwnPin(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	entryHandler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, entryHandler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	c.Kill("n3")
	c.Restart("n3")
	if open := dumpPinOpenCount(c, "n3"); open != 0 {
		t.Fatalf("after restart n3 holds %d pins, want 0", open)
	}
	if open := dumpPinOpenCount(c, "n1"); open != 1 {
		t.Fatalf("after n3 restarted n1 holds %d pins, want its 1", open)
	}
	drifted := dumpPinAdminHandler(t, c.Node("n3"))
	for _, call := range []struct {
		name string
		send func() (wire.RingAdminReply, *wire.RingError)
	}{
		{"keepalive", func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinKeepalive(t, drifted, proofCtx(t), opened.Snapshot)
		}},
		{"close", func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinClose(t, drifted, proofCtx(t), opened.Snapshot)
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			_, refusal := call.send()
			if refusal == nil {
				t.Fatalf("%s at n3 after restart succeeded; want a refusal", call.name)
			}
			if refusal.Code != cluster.CodeSnapshotEnded {
				t.Errorf("%s at n3 after restart answered %s: %s, want SNAPSHOT_ENDED", call.name, refusal.Code, refusal.Message)
			}
			for _, want := range []string{"is no longer held by node n3", "node n3 holds no snapshot with this id", "it restarted since the dump began"} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("the %s refusal %q does not name %q", call.name, refusal.Message, want)
				}
			}
			for _, id := range []string{"n1", "n2"} {
				if open := dumpPinOpenCount(c, id); open != 1 {
					t.Errorf("%s at pinless n3 changed node %s's pins to %d, want 1: it must send no DUMP_PIN", call.name, id, open)
				}
			}
		})
	}
	if stats := c.Node("n3").DumpSnapshotStats(); stats.Open != 0 || stats.Ended["closed"] != 0 {
		t.Errorf("n3 answered keepalive/close without a pin: open %d, closed-ended %d; want neither", stats.Open, stats.Ended["closed"])
	}
}

// TestDumpPinUserMismatchRefused (keepalive half, auth on): another user's keepalive and close
// are refused and send nothing, so the opener's pins remain.
func TestDumpPinUserMismatchRefused(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, handler, dumpPinUserCtx(t, "ada"))
	if refusal != nil {
		t.Fatalf("dump_open by ada was refused %s: %s", refusal.Code, refusal.Message)
	}
	for _, call := range []struct {
		name string
		send func() (wire.RingAdminReply, *wire.RingError)
	}{
		{"keepalive", func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinKeepalive(t, handler, dumpPinUserCtx(t, "bob"), opened.Snapshot)
		}},
		{"close", func() (wire.RingAdminReply, *wire.RingError) {
			return dumpPinClose(t, handler, dumpPinUserCtx(t, "bob"), opened.Snapshot)
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			_, refusal := call.send()
			if refusal == nil {
				t.Fatalf("bob's %s through ada's session succeeded; want a refusal", call.name)
			}
			if refusal.Code != cluster.CodePermissionDenied {
				t.Errorf("bob's %s answered %s: %s, want PERMISSION_DENIED", call.name, refusal.Code, refusal.Message)
			}
			if want := "dump snapshot " + hexPrefix(opened.Snapshot) + " was opened by another user"; !strings.Contains(refusal.Message, want) {
				t.Errorf("the refusal %q does not name %q", refusal.Message, want)
			}
			for _, id := range []string{"n1", "n2", "n3"} {
				if open := dumpPinOpenCount(c, id); open != 1 {
					t.Errorf("bob's %s changed node %s's pins to %d, want 1: it must send no DUMP_PIN", call.name, id, open)
				}
			}
		})
	}
	reply, refusal := dumpPinKeepalive(t, handler, dumpPinUserCtx(t, "ada"), opened.Snapshot)
	if refusal != nil {
		t.Fatalf("ada's keepalive was refused %s: %s", refusal.Code, refusal.Message)
	}
	if reply.Nodes != 3 {
		t.Errorf("ada's keepalive found %d nodes, want 3", reply.Nodes)
	}
	if _, refusal := dumpPinClose(t, handler, dumpPinUserCtx(t, "ada"), opened.Snapshot); refusal != nil {
		t.Fatalf("ada's close was refused %s: %s", refusal.Code, refusal.Message)
	}
}

func hexPrefix(id []byte) string {
	if len(id) < 4 {
		return ""
	}
	const digits = "0123456789abcdef"
	out := make([]byte, 8)
	for i := 0; i < 4; i++ {
		out[2*i] = digits[id[i]>>4]
		out[2*i+1] = digits[id[i]&0xf]
	}
	return string(out)
}

// TestDumpCloseCancelledContextClosesEveryMemberPin: dump_close fans its close out on a context
// that survives the request's cancellation, so every member drops its pin and the reply counts
// them.
func TestDumpCloseCancelledContextClosesEveryMemberPin(t *testing.T) {
	c, _ := dumpPinSetup(t, harness.Options{})
	handler := dumpPinAdminHandler(t, c.Node("n1"))
	opened, refusal := dumpPinOpen(t, handler, proofCtx(t))
	if refusal != nil {
		t.Fatalf("dump_open was refused %s: %s", refusal.Code, refusal.Message)
	}
	ctx, cancel := context.WithCancel(proofCtx(t))
	cancel()
	closed, refusal := dumpPinClose(t, handler, ctx, opened.Snapshot)
	if refusal != nil {
		t.Fatalf("dump_close with an ended context was refused %s: %s", refusal.Code, refusal.Message)
	}
	if closed.Nodes != 3 {
		t.Errorf("dump_close with an ended context closed %d nodes, want 3", closed.Nodes)
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		if open := dumpPinOpenCount(c, id); open != 0 {
			t.Errorf("after dump_close whose context ended, node %s holds %d pins, want 0", id, open)
		}
	}
}
