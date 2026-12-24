package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The quorum stamp's tests (BUG-1012): a real controlLease stamped by a real renewer round over
// the scripted lease clock and control channel of renewer_test.go, so every age is exact.

// failingSeat is a leader whose quorum round takes the script's round and then fails when err is set.
type failingSeat struct {
	*scriptControl
	err error
}

func (s *failingSeat) VerifyLeader() (time.Duration, error) {
	took, _ := s.scriptControl.VerifyLeader()
	return took, s.err
}

// stampedRound is a renewer over a real controlLease whose rounds take what the script says.
type stampedRound struct {
	clock  *scriptClock
	script *scriptControl
	seat   *failingSeat
	lease  *controlLease
	cfg    machine.LeaseConfig
	r      *renewer
}

func newStampedRound(leader bool, hb time.Duration) *stampedRound {
	clock := &scriptClock{now: 10 * time.Second}
	script := &scriptControl{clock: clock, leader: leader, stop: func() {}}
	cfg := machine.LeaseConfig{Heartbeat: hb, StepDown: 2 * time.Second, Members: 3, WallClock: true}
	lease := &controlLease{cfg: func() machine.LeaseConfig { return cfg }, clock: clock}
	seat := &failingSeat{scriptControl: script}
	r := newRenewer(renewerDeps{
		Self: "a", Clock: clock, Control: script, Seat: seat, Lease: lease,
		Config:    func() machine.LeaseConfig { return cfg },
		Committed: func() uint64 { return 5 },
		Applied:   func() leaseApplied { return leaseApplied{StateSeq: 40} },
		Report:    func(error) {},
		Warn:      func(string) {},
	})
	r.freeze = newFreezeWatch(clock, time.Now)
	return &stampedRound{clock: clock, script: script, seat: seat, lease: lease, cfg: cfg, r: r}
}

// run is one renewal round that takes took, and returns the round's start.
func (s *stampedRound) run(took time.Duration) time.Duration {
	s.script.round = took
	return s.r.round(context.Background(), s.cfg)
}

// TestAQuorumRoundIsAgedFromItsStart is BUG-1012's reproduction, for a leader's own round and a
// follower's ask. A round that starts at t=0 and returns at t=250 ms vouches for a majority that
// answered a question asked no earlier than t=0. At t=550 ms, with a heartbeat of 100 ms, that
// majority is 550 ms old, over the bound of 500 ms; aged from the round's end it read as 300 ms.
func TestAQuorumRoundIsAgedFromItsStart(t *testing.T) {
	const hb = 100 * time.Millisecond
	for _, role := range []struct {
		name   string
		leader bool
	}{{"leader", true}, {"follower", false}} {
		t.Run(role.name, func(t *testing.T) {
			s := newStampedRound(role.leader, hb)
			if _, _, dated := s.lease.QuorumAge(); dated || s.lease.QuorumLost() {
				t.Fatalf("before any round: dated %v, lost %v, want an undated quorum that is not lost", dated, s.lease.QuorumLost())
			}
			start := s.run(250 * time.Millisecond)
			s.clock.advance(300 * time.Millisecond)
			now := s.clock.BootNow()
			age, bound, dated := s.lease.QuorumAge()
			if !dated || bound != 5*hb {
				t.Fatalf("after a round: dated %v, bound %v, want a dated quorum and a bound of %v", dated, bound, 5*hb)
			}
			// Each clock reading moves the script clock a microsecond, so the age is exact to a few.
			if want := now - start; age < want || age > want+10*time.Microsecond {
				t.Errorf("a round that took 250 ms, read 300 ms after it returned: the quorum age is %v, want %v, counted from the round's start", age, want)
			}
			if !s.lease.QuorumLost() {
				t.Errorf("the majority this round confirmed is %v old, over the bound of %v, yet QuorumLost is false", now-start, bound)
			}
		})
	}
}

// TestAShortQuorumRoundStaysFreshWithinTheBound is the control of the test above: a round of
// 10 ms read 150 ms later is 160 ms old and inside the bound, so the stamp is not just early.
func TestAShortQuorumRoundStaysFreshWithinTheBound(t *testing.T) {
	for _, leader := range []bool{true, false} {
		s := newStampedRound(leader, 100*time.Millisecond)
		s.run(10 * time.Millisecond)
		s.clock.advance(150 * time.Millisecond)
		if age, _, _ := s.lease.QuorumAge(); s.lease.QuorumLost() || age > 161*time.Millisecond {
			t.Errorf("leader %v: a 10 ms round read 150 ms later has age %v and lost %v, want about 160 ms and not lost", leader, age, s.lease.QuorumLost())
		}
	}
}

// TestAFailedQuorumRoundLeavesTheStampOfTheLastGoodOne covers a leader that is cut or deposed
// mid-round: the round that fails stamps nothing, so the age keeps counting from the start of
// the last round that confirmed a majority.
func TestAFailedQuorumRoundLeavesTheStampOfTheLastGoodOne(t *testing.T) {
	s := newStampedRound(true, 100*time.Millisecond)
	good := s.run(20 * time.Millisecond)
	s.seat.err = errors.New("leadership lost")
	s.run(200 * time.Millisecond)
	now := s.clock.BootNow()
	age, _, _ := s.lease.QuorumAge()
	if want := now - good; age < want || age > want+10*time.Microsecond {
		t.Errorf("after a failed round the quorum age is %v, want %v, still counted from the last good round's start", age, want)
	}
}

// TestBug1260TwoLateAnswersARoundLoseNoQuorum is bug-1260: with every Raft answer 120 ms late a
// leader's check takes two answers, 240 ms, and just before a round ends the last confirmed one
// began two rounds ago, up to 480 ms. All voters answer, so the node must keep serving; a node
// that has confirmed nothing for five heartbeats is cut off and must refuse.
func TestBug1260TwoLateAnswersARoundLoseNoQuorum(t *testing.T) {
	const hb, twoAnswers = 100 * time.Millisecond, 240 * time.Millisecond
	for _, leader := range []bool{true, false} {
		s := newStampedRound(leader, hb)
		start := s.run(twoAnswers)
		s.clock.advance(start + 2*twoAnswers - s.clock.BootNow())
		if age, bound, _ := s.lease.QuorumAge(); s.lease.QuorumLost() {
			t.Errorf("leader %v: a round of two 120 ms late answers, with the next about to end: quorum lost at age %v, bound %v; want it held", leader, age, bound)
		}
		s.clock.advance(start + 5*hb + 10*time.Millisecond - s.clock.BootNow())
		if age, bound, _ := s.lease.QuorumAge(); !s.lease.QuorumLost() {
			t.Errorf("leader %v: nothing confirmed for %v and the quorum is still held (bound %v); want it lost past five heartbeats", leader, age, bound)
		}
	}
}
