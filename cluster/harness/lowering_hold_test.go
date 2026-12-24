package harness_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// The lowering schedules H2a and H2b (BUG-1022). step_down_ms is raised to
// 4000 (B_old 4100) and lowered to 1000 while an owner O applies late. O, still live and still asking
// for leases, is then committed down, and the new owner N of O's slot serves it. The check, from the lease trace and N's first
// acknowledged write on the slot: N serves no earlier than the end of the last lease of the old length
// O was renewed (its renewal time plus 4000 ms, an upper bound on the lease's end, which counts from
// the round's start).

const (
	h2Raised  = 4000
	h2Lowered = 1000
	// h2DownAfter is when O is committed down, after N applied the lowering at t0: after N's own
	// window of B_old (4100 ms) from its feed has ended, so only G2 and the anchor can keep O from
	// holding a lease of the old length past N's first serve.
	h2DownAfter = 4300 * time.Millisecond
)

// h2World is the ring of H2a and H2b: three voters and an RF 3 database. Detection is off: O stays
// live while it is committed down, and a detector would propose it again.
type h2World struct {
	c       *harness.Cluster
	leader  string
	o, n    string   // the slot's owner and the copy that takes it over, both followers
	ids     []string // documents owned by O with N as their copy
	written int
	// term is the term the leader leads once the setup is done; the held phase must not change it.
	term uint64
}

func h2Setup(t *testing.T) *h2World {
	t.Helper()
	return h2SetupOwnedBy(t, false)
}

// h2SetupOwnedBy is h2Setup with O the leader when ownerLeads, N a follower either way.
func h2SetupOwnedBy(t *testing.T, ownerLeads bool) *h2World {
	t.Helper()
	if os.Getenv("HOARDDB_HARNESS_FAULT") == "" {
		t.Skip("a fault-table row; set HOARDDB_HARNESS_FAULT=1")
	}
	// The schedules hold the leader's or O's apply and depend on who leads: a 1 s Raft timeout keeps a
	// loaded host's pauses from electing another leader, no stall handover keeps a held leader leading,
	// and AssertLeadershipHeld reports an election that happened anyway.
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, CaptureLog: true, RaftTimeout: time.Second, NoStallHandOver: true})
	w := &h2World{c: c, leader: c.AwaitLeader(10 * time.Second)}
	probe := c.Node(w.leader)
	openEpochAtTheLoweredBound(t, c, w.leader)
	if _, err := probe.CreateDatabaseRF(proofCtx(t), proofDB, 3); err != nil {
		t.Fatalf("creating the RF=3 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, probe); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	for i := 0; len(w.ids) < 200 && i < 20000; i++ {
		id := fmt.Sprintf("h2-%d", i)
		owner, copies, err := probe.Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		// O and N are the two followers, so holding the leader's apply never holds N's; or O is
		// the leader and N a follower.
		if (owner == w.leader) != ownerLeads || len(copies) != 3 || copies[0] != owner || copies[1] == w.leader {
			continue
		}
		if w.o == "" {
			w.o, w.n = owner, copies[1]
		}
		if owner == w.o && copies[1] == w.n {
			w.ids = append(w.ids, id)
		}
	}
	if len(w.ids) < 50 {
		t.Fatalf("found %d documents with the owner and next copy wanted (owner leads: %v), want 50", len(w.ids), ownerLeads)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(w.leader).SetSetting(ctx, "step_down_ms", h2Raised); err != nil {
		t.Fatalf("raising step_down_ms to %d: %v", h2Raised, err)
	}
	c.AwaitConverged(10 * time.Second)
	// The leases AwaitLeases sees can predate the raise; the scenario needs O holding one of the old
	// length when the lowering commits.
	w.c.Await(fmt.Sprintf("%s to renew a lease of %d ms", w.o, h2Raised), 30*time.Second, func() bool {
		for _, renewal := range w.c.Renewals(w.o) {
			if renewal.StepDown == h2Raised*time.Millisecond {
				return true
			}
		}
		return false
	})
	w.term = c.Node(w.leader).RaftTerm()
	return w
}

// openEpochAtTheLoweredBound commits step_down_ms 1000 and then moves the epoch, by committing a
// follower down and active again, so the epoch the scenario runs in starts at B_new. Each state fed
// inside an epoch whose first state carries a larger bound reads to the handoff as a lowering and
// starts the old window again from its own feed (rememberLowering), so the commits that follow L's
// release in H2b would hold N past O's last lease with no anchor at all, and H2b would prove nothing.
func openEpochAtTheLoweredBound(t *testing.T, c *harness.Cluster, leader string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(leader).SetSetting(ctx, "step_down_ms", h2Lowered); err != nil {
		t.Fatalf("committing step_down_ms %d before the epoch move: %v", h2Lowered, err)
	}
	var follower string
	for _, member := range c.Node(leader).State().Members {
		if member.ID != leader {
			follower = member.ID
			break
		}
	}
	epoch := c.Node(leader).State().Epoch
	for _, state := range []string{"down", "active"} {
		if err := c.Node(leader).SetMemberStateForTest(ctx, follower, state); err != nil {
			t.Fatalf("committing %s %s to move the epoch: %v", follower, state, err)
		}
	}
	if got := c.Node(leader).State().Epoch; got < epoch+2 {
		t.Fatalf("precondition not met: the epoch is %d after %s went down and active, want at least %d", got, follower, epoch+2)
	}
	c.AwaitConverged(10 * time.Second)
}

// awaitLowered waits until N has applied the lowering at s and returns that moment, t0.
func (w *h2World) awaitLowered(t *testing.T, s int64) time.Time {
	t.Helper()
	w.c.Await(fmt.Sprintf("%s to apply the lowering at %d", w.n, s), 20*time.Second, func() bool { return w.c.AppliedSeq(w.n) >= s })
	return time.Now()
}

// firstServe commits O down at downAt, then writes O's documents through N until one is
// acknowledged, and returns when. Until N's barrier ends, N refuses or forwards to O.
func (w *h2World) firstServe(t *testing.T, downAt time.Time) time.Time {
	t.Helper()
	time.Sleep(time.Until(downAt)) // sleep-lint:allow the scenario's schedule is the test: O is committed down at t0 + h2DownAfter
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := w.c.Node(w.leader).SetMemberStateForTest(ctx, w.o, "down"); err != nil {
		t.Fatalf("committing %s down: %v", w.o, err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && w.written < len(w.ids) {
		id := w.ids[w.written]
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := w.c.Node(w.n).Insert(ctx, proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "h2"}})
		cancel()
		w.written++
		if err == nil {
			return time.Now()
		}
		time.Sleep(20 * time.Millisecond) // sleep-lint:allow write cadence while N's barrier holds the slot
	}
	t.Fatalf("%s acknowledged no write on %s's slots within 60 s of its down commit (background: %v)", w.n, w.o, w.c.BackgroundErrors())
	return time.Time{}
}

// check is the assertion: N's first serve is no earlier than the end of O's last lease of the old length.
func (w *h2World) check(t *testing.T, t0, served time.Time) {
	t.Helper()
	var last time.Time
	for _, renewal := range w.c.Renewals(w.o) {
		if renewal.StepDown == h2Raised*time.Millisecond && renewal.Seen.After(last) {
			last = renewal.Seen
		}
	}
	if last.IsZero() {
		lengths := map[time.Duration]int{}
		for _, renewal := range w.c.Renewals(w.o) {
			lengths[renewal.StepDown]++
		}
		t.Fatalf("precondition not met: %s's lease trace holds no renewal of the old length (renewals by length: %v)", w.o, lengths)
	}
	end := last.Add(h2Raised * time.Millisecond)
	t.Logf("t0 %s; %s's last renewal of the old length at t0+%v, its lease ends by t0+%v; %s first served at t0+%v",
		t0.Format(time.StampMilli), w.o, last.Sub(t0), end.Sub(t0), w.n, served.Sub(t0))
	if served.Before(end) {
		t.Fatalf("%s served %s's slot at t0+%v, inside the lease of the old length %s was renewed at t0+%v (ends t0+%v)",
			w.n, w.o, served.Sub(t0), w.o, last.Sub(t0), end.Sub(t0))
	}
}

// TestAHoldCoversTheLeaseOfAnOwnerThatAppliedTheLoweringLagged is H2a, BUG-1022's named test. O, a
// follower, applies late (HoldApply), so its lease settings stay at 4000 after the lowering. Before G2
// the leader kept granting O leases of the old length; G2 refuses them once the leader applied the
// lowering, so N's window, B_old after the anchor, covers the last one.
func TestAHoldCoversTheLeaseOfAnOwnerThatAppliedTheLoweringLagged(t *testing.T) {
	w := h2Setup(t)
	releaseO := w.c.HoldApply(w.o)
	defer releaseO()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.c.Node(w.leader).SetSetting(ctx, "step_down_ms", h2Lowered); err != nil {
		t.Fatalf("lowering step_down_ms to %d: %v", h2Lowered, err)
	}
	s := w.c.Node(w.leader).State().PriorStopBoundSeq
	if s == 0 {
		t.Fatal("precondition not met: the lowering left no PriorStopBoundSeq")
	}
	t0 := w.awaitLowered(t, s)
	served := w.firstServe(t, t0.Add(h2DownAfter))
	w.c.AssertLeadershipHeld(w.leader, w.term)
	releaseO()
	w.check(t, t0, served)
}

// TestALoweredWindowCoversALeaderThatAppliedItLate. The leader L and O both apply late; the lowering
// is proposed from a goroutine, since L's apply is held. L stops granting when the lowering commits,
// since its state machine no longer covers what the cluster committed (G1, BUG-1200), and grants
// again once it applies the lowering at t0 + 2000, under G2. N's window must still cover O's last
// lease of the old length. Before G1 covered the commit index, L kept granting leases of the old
// length until t0 + 2000 and the anchor alone kept N's window open; the anchor's own witness is now
// handoff_anchor_test.go:TestALateLeadersGrantDoesNotEndALoweredWindow. Each hold covers fewer than
// ten commits (HoldApply's godoc warning).
func TestALoweredWindowCoversALeaderThatAppliedItLate(t *testing.T) {
	w := h2Setup(t)
	releaseL := w.c.HoldApply(w.leader)
	defer releaseL()
	releaseO := w.c.HoldApply(w.o)
	defer releaseO()
	before := w.c.AppliedSeq(w.n)
	lowered := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		lowered <- w.c.Node(w.leader).SetSetting(ctx, "step_down_ms", h2Lowered)
	}()
	w.c.Await(w.n+" to apply the lowering", 20*time.Second, func() bool {
		return w.c.Node(w.n).State().Settings.StepDownMs == h2Lowered
	})
	t0 := time.Now()
	s := w.c.Node(w.n).State().PriorStopBoundSeq
	if s <= before {
		t.Fatalf("precondition not met: N's lowering history is at %d, not after %d", s, before)
	}
	time.Sleep(time.Until(t0.Add(2 * time.Second))) // sleep-lint:allow L applies the lowering at t0 + 2000, the scenario's schedule
	releaseL()
	if err := <-lowered; err != nil {
		t.Fatalf("lowering step_down_ms to %d through the held leader: %v", h2Lowered, err)
	}
	served := w.firstServe(t, t0.Add(h2DownAfter))
	w.c.AssertLeadershipHeld(w.leader, w.term)
	releaseO()
	w.check(t, t0, served)
}
