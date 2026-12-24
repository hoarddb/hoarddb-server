package wire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The stalled leader's handover (BUG-1200): a leader whose own rounds are refused, k in a row, by an
// FSM that has not moved hands leadership over on a goroutine of its own, at most once per cooldown.
// The rounds run over the scripted clock of the pacing tests.

// stallSeat is a leader whose FSM never covers what the cluster committed: every own round is
// refused with missing as the log index it lacks.
type stallSeat struct {
	*scriptControl
	missing uint64
	covered func(target uint64) bool
	// floor is the FSM's applied floor; nil is an FSM that applies nothing.
	floor    func() uint64
	handOver func() (string, error)
	attempts atomic.Int32
	// term is the seat's Raft term; 0 reads as the script's term 3.
	term atomic.Uint64
	// commitCovered says the FSM covers the commit index read now; nil is an FSM that does not.
	commitCovered func() bool
}

func (s *stallSeat) CoversCommit() bool { return s.commitCovered != nil && s.commitCovered() }

func (s *stallSeat) Term() uint64 {
	if term := s.term.Load(); term != 0 {
		return term
	}
	return s.scriptControl.Term()
}

func (s *stallSeat) LeaderStateApplied() (bool, uint64) { return false, s.missing }
func (s *stallSeat) StateCovers(target uint64) bool     { return s.covered(target) }
func (s *stallSeat) AppliedFloor() uint64 {
	if s.floor == nil {
		return 0
	}
	return s.floor()
}
func (s *stallSeat) HandOver() (string, error) {
	s.attempts.Add(1)
	return s.handOver()
}

// stallRig is a renewer over a stallSeat and the warn lines it wrote.
type stallRig struct {
	r     *renewer
	seat  *stallSeat
	clock *scriptClock
	cfg   machine.LeaseConfig
	warns []string
}

func newStallRig(t *testing.T, seat *stallSeat) *stallRig {
	t.Helper()
	clock := &scriptClock{now: 10 * time.Second}
	seat.scriptControl = &scriptControl{clock: clock, leader: true}
	rig := &stallRig{seat: seat, clock: clock, cfg: machine.LeaseConfig{Heartbeat: 100 * time.Millisecond, StepDown: 2 * time.Second, Members: 3, WallClock: true}}
	rig.r = newRenewer(renewerDeps{
		Self: "a", Clock: clock, Control: seat.scriptControl, Seat: seat, Lease: &scriptQuorum{},
		Config:    func() machine.LeaseConfig { return rig.cfg },
		Committed: func() uint64 { return 5 },
		Applied:   func() leaseApplied { return leaseApplied{StateSeq: 40} },
		Report:    func(error) {},
		Warn:      func(line string) { rig.warns = append(rig.warns, line) },
	})
	rig.r.freeze = newFreezeWatch(clock, time.Now)
	rig.r.awaitRound = func(done <-chan struct{}, _ time.Duration) bool {
		<-done
		return true
	}
	return rig
}

// rounds runs n rounds a heartbeat apart, letting each handover it starts finish before the next.
func (rig *stallRig) rounds(n int) {
	for range n {
		rig.r.round(context.Background(), rig.cfg)
		rig.r.handOver.wg.Wait()
		rig.clock.advance(rig.cfg.Heartbeat)
	}
}

// warnsWith counts the warn lines that contain text.
func (rig *stallRig) warnsWith(text string) int {
	count := 0
	for _, line := range rig.warns {
		if strings.Contains(line, text) {
			count++
		}
	}
	return count
}

func stuck(uint64) bool { return false }

// TestFourStuckRoundsDoNotHandOver: k is 5. Four refused rounds of a stuck FSM start no handover;
// the fifth starts one.
func TestFourStuckRoundsDoNotHandOver(t *testing.T) {
	rig := newStallRig(t, &stallSeat{missing: 7, covered: stuck, handOver: func() (string, error) { return "b", nil }})
	// k is 5 (500 ms at heartbeat_ms 100); the literals pin it.
	rig.rounds(4)
	if got := rig.seat.attempts.Load(); got != 0 {
		t.Fatalf("4 stuck rounds started %d handovers, want none", got)
	}
	rig.rounds(1)
	if got := rig.seat.attempts.Load(); got != 1 {
		t.Fatalf("5 stuck rounds started %d handovers, want 1", got)
	}
}

// TestAMovingFSMNeverHandsOver: every round is refused, but each time the FSM has covered the index
// the run waited for (it is busy, not stuck), so the run restarts and never reaches k.
func TestAMovingFSMNeverHandsOver(t *testing.T) {
	seat := &stallSeat{missing: 10, handOver: func() (string, error) { return "b", nil }}
	seat.covered = func(target uint64) bool { return target < seat.missing }
	rig := newStallRig(t, seat)
	for range 50 {
		rig.rounds(1)
		seat.missing++
	}
	if got := seat.attempts.Load(); got != 0 {
		t.Fatalf("an FSM that moved every round was handed over %d times", got)
	}
	if refused, longest := rig.r.counts.refused.Load(), rig.r.counts.longestRun.Load(); refused != 50 || longest != 1 {
		t.Fatalf("%d refused rounds and a longest run of %d, want 50 and 1", refused, longest)
	}
}

// TestASlowButMovingBarrierNeverHandsOver: a new leader whose term barrier is unapplied (missing 0)
// refuses every round, but its FSM applies more of the older terms' entries between rounds. It is
// slow, not stalled, so the run restarts each time its applied floor rises and never reaches k
// (a stalled run restarts when the applied floor rises).
func TestASlowButMovingBarrierNeverHandsOver(t *testing.T) {
	var floor atomic.Uint64
	floor.Store(100)
	seat := &stallSeat{covered: stuck, floor: floor.Load, handOver: func() (string, error) { return "b", nil }}
	rig := newStallRig(t, seat)
	for range 50 {
		rig.rounds(1)
		floor.Add(3)
	}
	if got := seat.attempts.Load(); got != 0 {
		t.Fatalf("a new leader whose barrier moved every round was handed over %d times", got)
	}
	if refused, barrier, longest := rig.r.counts.refused.Load(), rig.r.counts.refusedBarrier.Load(), rig.r.counts.longestRun.Load(); refused != 50 || barrier != 50 || longest != 1 {
		t.Fatalf("%d refused (%d barrier) and a longest run of %d, want 50, 50 and 1", refused, barrier, longest)
	}
}

// TestAStalledBarrierHandsOver: the same new leader with an FSM that applies nothing (its floor
// stays put) is stalled, and hands over at k. With the floor moving only every other round the run
// still never reaches k.
func TestAStalledBarrierHandsOver(t *testing.T) {
	rig := newStallRig(t, &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: func() (string, error) { return "b", nil }})
	rig.rounds(stallHandOverRounds - 1)
	if got := rig.seat.attempts.Load(); got != 0 {
		t.Fatalf("%d stalled barrier rounds started %d handovers, want none", stallHandOverRounds-1, got)
	}
	rig.rounds(1)
	if got := rig.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d stalled barrier rounds started %d handovers, want 1", stallHandOverRounds, got)
	}

	var floor atomic.Uint64
	every := &stallSeat{covered: stuck, floor: floor.Load, handOver: func() (string, error) { return "b", nil }}
	slow := newStallRig(t, every)
	for i := range 40 {
		slow.rounds(1)
		if i%2 == 1 {
			floor.Add(1)
		}
	}
	if got := every.attempts.Load(); got != 0 || slow.r.counts.longestRun.Load() != 2 {
		t.Fatalf("a barrier moving every other round: %d handovers, longest run %d; want 0 and 2", got, slow.r.counts.longestRun.Load())
	}
}

// TestBug1200ABarrierWaitingToCommitDoesNotHandOver: a new leader whose term barrier waits for
// slow followers to commit it, with an FSM that already covers the commit index, refuses every
// round but counts none of them toward a handover: a successor meets the same followers. The same
// leader whose FSM does not cover the commit index (a stalled apply) still hands over at k, and a
// barrier that waits to commit for a while before the apply stalls counts the stalled rounds
// only. Break: drop the CoversCommit check from noteStuckRound; the first case hands over.
func TestBug1200ABarrierWaitingToCommitDoesNotHandOver(t *testing.T) {
	handOver := func() (string, error) { return "b", nil }
	waiting := &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: handOver, commitCovered: func() bool { return true }}
	rig := newStallRig(t, waiting)
	rig.rounds(50)
	if got := waiting.attempts.Load(); got != 0 {
		t.Fatalf("a barrier waiting to commit, FSM covering the commit index, was handed over %d times", got)
	}
	if refused, barrier, longest := rig.r.counts.refused.Load(), rig.r.counts.refusedBarrier.Load(), rig.r.counts.longestRun.Load(); refused != 50 || barrier != 50 || longest != 0 {
		t.Fatalf("%d refused (%d barrier) and a longest run of %d, want 50, 50 and 0", refused, barrier, longest)
	}

	stalled := newStallRig(t, &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: handOver, commitCovered: func() bool { return false }})
	stalled.rounds(stallHandOverRounds)
	if got := stalled.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d barrier rounds with a stalled apply started %d handovers, want 1", stallHandOverRounds, got)
	}

	var covered atomic.Bool
	covered.Store(true)
	mixed := newStallRig(t, &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: handOver, commitCovered: covered.Load})
	mixed.rounds(stallHandOverRounds - 1)
	covered.Store(false)
	mixed.rounds(stallHandOverRounds - 1)
	if got := mixed.seat.attempts.Load(); got != 0 {
		t.Fatalf("%d waiting rounds then %d stalled ones started %d handovers, want none", stallHandOverRounds-1, stallHandOverRounds-1, got)
	}
	mixed.rounds(1)
	if got := mixed.seat.attempts.Load(); got != 1 {
		t.Fatalf("the %dth stalled round started %d handovers, want 1", stallHandOverRounds, got)
	}
}

// TestAHandoverDoesNotBlockTheRenewer: the handover runs on its own goroutine. While it waits the
// renewer keeps running rounds a heartbeat apart, and starts no second handover.
func TestAHandoverDoesNotBlockTheRenewer(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	rig := newStallRig(t, &stallSeat{missing: 7, covered: stuck, handOver: func() (string, error) {
		started <- struct{}{}
		<-release
		return "b", nil
	}})
	rounds := func(n int) {
		for range n {
			rig.r.round(context.Background(), rig.cfg)
			rig.clock.advance(rig.cfg.Heartbeat)
		}
	}
	// The rounds run on a goroutine of their own, so a renewer that waits for the handover fails
	// this test instead of hanging it.
	done := make(chan struct{})
	go func() {
		defer close(done)
		rounds(stallHandOverRounds + 20)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the handover did not start at k")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("the renewer's rounds waited for the handover in flight")
	}
	if got := rig.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d handovers were started while one was in flight, want 1", got)
	}
	close(release)
	rig.r.handOver.wg.Wait()
}

// TestBug1200AStalledLeaderWithNoSuccessorKeepsRefusing: no other voter takes over. The leader keeps
// leading and its rounds stay refused (it renews nothing), it writes one line saying what to do, and
// it tries again only after the cooldown.
func TestBug1200AStalledLeaderWithNoSuccessorKeepsRefusing(t *testing.T) {
	refused := errors.New("to b: the target is behind")
	rig := newStallRig(t, &stallSeat{missing: 7, covered: stuck, handOver: func() (string, error) { return "", refused }})
	rig.rounds(stallHandOverRounds)
	if got := rig.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d handovers at k, want 1", got)
	}
	// Up to just before the cooldown ends: no second attempt.
	rig.rounds(int(stallHandOverCooldown/rig.cfg.Heartbeat) - 2)
	if got := rig.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d handovers inside the %v cooldown, want 1", got, stallHandOverCooldown)
	}
	if !rig.seat.IsLeader() || len(rig.seat.valid) != 0 {
		t.Fatalf("leader %v, renewals decided %d; want the leader kept and no own round renewed", rig.seat.IsLeader(), len(rig.seat.valid))
	}
	if got := rig.warnsWith("Restart this node; check its disk"); got != 1 {
		t.Fatalf("%d no-successor lines, want 1: %q", got, rig.warns)
	}
	rig.rounds(3)
	if got := rig.seat.attempts.Load(); got != 2 {
		t.Fatalf("%d handovers once the cooldown passed, want 2", got)
	}
	if got := rig.warnsWith("Restart this node; check its disk"); got != 1 {
		t.Fatalf("%d no-successor lines in one stall, want 1: %q", got, rig.warns)
	}
}

// TestBug1200AStuckRunEndsWithLeadership: a stuck run belongs to one term of leadership. A leader
// whose barrier-phase run reached a handover, then followed past the cooldown, and leads again in an
// idle ring (nothing applied in between, so its floor is where it was) starts a new run: its first
// refused round hands nothing over. The same holds for a run of four that never reached k, after a
// long time as follower, and for a new term seen without a follower round in between.
func TestBug1200AStuckRunEndsWithLeadership(t *testing.T) {
	handedOnce := newStallRig(t, &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: func() (string, error) { return "b", nil }})
	handedOnce.rounds(stallHandOverRounds)
	if got := handedOnce.seat.attempts.Load(); got != 1 {
		t.Fatalf("%d handovers at k, want 1", got)
	}
	handedOnce.seat.leader = false
	handedOnce.rounds(int(2 * stallHandOverCooldown / handedOnce.cfg.Heartbeat))
	handedOnce.seat.leader = true
	handedOnce.rounds(1)
	if got := handedOnce.seat.attempts.Load(); got != 1 {
		t.Fatalf("a leader again after a stuck run handed over on its first refused round: %d handovers, want 1 (longest run %d)",
			got, handedOnce.r.counts.longestRun.Load())
	}

	shortRun := newStallRig(t, &stallSeat{covered: stuck, floor: func() uint64 { return 100 }, handOver: func() (string, error) { return "b", nil }})
	shortRun.rounds(stallHandOverRounds - 1)
	shortRun.seat.leader = false
	shortRun.rounds(int(time.Hour / shortRun.cfg.Heartbeat / 100))
	shortRun.clock.advance(time.Hour)
	shortRun.seat.leader = true
	shortRun.rounds(1)
	if got := shortRun.seat.attempts.Load(); got != 0 {
		t.Fatalf("four refusals, a long time as follower, one refusal as leader: %d handovers, want none", got)
	}

	newTerm := newStallRig(t, &stallSeat{missing: 7, covered: stuck, handOver: func() (string, error) { return "b", nil }})
	newTerm.rounds(stallHandOverRounds - 1)
	newTerm.seat.term.Store(5)
	newTerm.rounds(1)
	if got := newTerm.seat.attempts.Load(); got != 0 {
		t.Fatalf("four refusals in term 3 and one in term 5: %d handovers, want none", got)
	}
}

// TestBug1200ANewStallWarnsAgain: the no-successor line is written once per stall, and a stall in a
// later term of leadership is a new one: it gets its own line.
func TestBug1200ANewStallWarnsAgain(t *testing.T) {
	rig := newStallRig(t, &stallSeat{missing: 7, covered: stuck, handOver: func() (string, error) { return "", nil }})
	rig.rounds(stallHandOverRounds + 1)
	if got := rig.warnsWith("Restart this node; check its disk"); got != 1 {
		t.Fatalf("%d no-successor lines in the first stall, want 1: %q", got, rig.warns)
	}
	rig.seat.leader = false
	rig.rounds(int(2 * stallHandOverCooldown / rig.cfg.Heartbeat))
	rig.seat.leader = true
	rig.rounds(stallHandOverRounds + 1)
	if got := rig.seat.attempts.Load(); got != 2 {
		t.Fatalf("%d handovers over two stalls, want 2", got)
	}
	if got := rig.warnsWith("Restart this node; check its disk"); got != 2 {
		t.Fatalf("%d no-successor lines over two stalls, want 2: %q", got, rig.warns)
	}
}

// TestBug1200NoKeepsLeadingLineOnceLeadershipIsGone: HandOver names no successor, with no error,
// when this node no longer leads (cluster.Raft.HandOver). The renewer then does not say it keeps
// leading and refuses every lease, nor tell the operator to restart it.
func TestBug1200NoKeepsLeadingLineOnceLeadershipIsGone(t *testing.T) {
	seat := &stallSeat{missing: 7, covered: stuck}
	seat.handOver = func() (string, error) {
		seat.leader = false
		return "", nil
	}
	rig := newStallRig(t, seat)
	rig.rounds(stallHandOverRounds + 2)
	if got := seat.attempts.Load(); got != 1 {
		t.Fatalf("%d handovers, want 1", got)
	}
	if got := rig.warnsWith("keeps leading"); got != 0 {
		t.Fatalf("a node that no longer leads wrote %d keeps-leading lines: %q", got, rig.warns)
	}
}

// orderSeat is a leader whose FSM covers what the cluster committed, and which records that the
// renewer asked.
type orderSeat struct {
	*scriptControl
	reads *[]string
}

func (s *orderSeat) LeaderStateApplied() (bool, uint64) {
	*s.reads = append(*s.reads, "gate")
	return true, 0
}

// TestBug1200AnOwnRoundReadsTheGateBeforeTheEpoch: the leader's own round checks G1 before it reads
// the committed epoch, so the epoch it confirms is at or below the commit index the check covered. A
// held leader refuses either way, so only the order of the reads shows a round that reads the epoch
// first. Break: call r.committed before r.seat.LeaderStateApplied in ownRound; red.
func TestBug1200AnOwnRoundReadsTheGateBeforeTheEpoch(t *testing.T) {
	var reads []string
	clock := &scriptClock{now: 10 * time.Second}
	seat := &orderSeat{scriptControl: &scriptControl{clock: clock, leader: true}, reads: &reads}
	cfg := machine.LeaseConfig{Heartbeat: 100 * time.Millisecond, StepDown: 2 * time.Second, Members: 3, WallClock: true}
	r := newRenewer(renewerDeps{
		Self: "a", Clock: clock, Control: seat.scriptControl, Seat: seat, Lease: &scriptQuorum{},
		Config: func() machine.LeaseConfig { return cfg },
		Committed: func() uint64 {
			reads = append(reads, "epoch")
			return 5
		},
		Applied: func() leaseApplied { return leaseApplied{StateSeq: 40} },
		Report:  func(error) {},
		Warn:    func(string) {},
	})
	r.awaitRound = func(done <-chan struct{}, _ time.Duration) bool {
		<-done
		return true
	}
	r.round(context.Background(), cfg)
	gate, epoch := slices.Index(reads, "gate"), slices.Index(reads, "epoch")
	if gate < 0 || epoch < 0 || epoch < gate {
		t.Fatalf("the own round read %v; want the gate before the epoch", reads)
	}
}
