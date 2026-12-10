package wire

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
)

func stageTwoState(n2 cluster.MemberState, keepRow bool) cluster.ClusterState {
	state := cluster.ClusterState{
		Voters:   []string{"n1"},
		Settings: cluster.Settings{DeadMs: 1000, ProbeIntervalMs: 100, ProbeTimeoutMs: 50, ProbeFailures: 3, FailoverMs: 500, HeartbeatMs: 100, StepDownMs: 1000},
		Members:  []cluster.Member{{ID: "n1", State: cluster.MemberActive}},
	}
	if keepRow {
		state.Members = append(state.Members, cluster.Member{ID: "n2", State: n2, Incarnation: 1})
	}
	return state
}

// leaderTickProposes runs a leader's probe tick an hour after the supervisor first saw n2 down
// and returns the members the detector would propose dead for.
func leaderTickProposes(s *supervisor) []string {
	cfg := s.cfg
	cfg.Leader = cfg.SelfID
	return s.det.Apply(machine.ProbeTick{At: s.clock.BootNow() + time.Hour}, cfg).ProposeDead
}

// TestOnStateEndsTheStageTwoTimerWhenTheDownRowGoes pins BUG-0936: the timer started for a down
// row ends when the applied state stops showing the member down (replaced to joining, declared
// dead, removed, or its row gone), so a leader never proposes dead for the next incarnation.
func TestOnStateEndsTheStageTwoTimerWhenTheDownRowGoes(t *testing.T) {
	cases := []struct {
		name    string
		to      cluster.MemberState
		keepRow bool
	}{
		{"replaced to joining", cluster.MemberJoining, true},
		{"declared dead", cluster.MemberDead, true},
		{"removed", cluster.MemberRemoved, true},
		{"row gone", cluster.MemberRemoved, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSupervisor(&Node{cl: &clusterParts{net: &peer.Network{}, ctrl: &control.Control{}}, cfg: NodeConfig{NodeID: "n1"}})
			s.onState(stageTwoState(cluster.MemberDown, true))
			if got := leaderTickProposes(s); !slices.Equal(got, []string{"n2"}) {
				t.Fatalf("control: a member still down proposed %v, want [n2] (the timer must exist for this test to mean anything)", got)
			}
			// The control tick consumed the timer; arm it again from the down state.
			s.onState(stageTwoState(cluster.MemberActive, true))
			s.onState(stageTwoState(cluster.MemberDown, true))
			s.onState(stageTwoState(tc.to, tc.keepRow))
			if got := leaderTickProposes(s); len(got) != 0 {
				t.Fatalf("after n2 went %s the leader proposed dead for %v", tc.name, got)
			}
		})
	}
}

// TestOnStateForgetsTheFailureRunWhenAMemberReturnsAsANewIncarnation pins BUG-1089: a dead id
// that joins again is a new life, so the failures counted and the report made against the old
// one must not stand in for the new one. The state may skip the unprobed interval, so the
// incarnation is the only sign.
func TestOnStateForgetsTheFailureRunWhenAMemberReturnsAsANewIncarnation(t *testing.T) {
	s := newSupervisor(&Node{cl: &clusterParts{}, cfg: NodeConfig{NodeID: "n1"}})
	s.onState(stageTwoState(cluster.MemberActive, true))
	s.cfg.Leader = "n3" // n1 observes; it never proposes
	failures := func(first time.Duration) (reports int) {
		for i := range 3 {
			at := first + time.Duration(i)*time.Second
			reports += len(s.det.Apply(machine.ProbeResult{Subject: "n2", StartedAt: at, At: at + 500*time.Millisecond}, s.cfg).Report)
		}
		return reports
	}
	if got := failures(0); got != 1 {
		t.Fatalf("control: first life's 3 failures made %d reports, want 1", got)
	}
	again := stageTwoState(cluster.MemberActive, true)
	again.Members[1].Incarnation = 2
	s.onState(again)
	if got := failures(10 * time.Second); got != 1 {
		t.Fatalf("the new incarnation's 3 failures made %d reports, want 1", got)
	}
}

// TestAFailedReportAboutAReplacedLifeIsNotSentAgain: BUG-1089. A report that was in flight when
// the member's incarnation changed and then failed must not re-arm the resend for the new life.
func TestAFailedReportAboutAReplacedLifeIsNotSentAgain(t *testing.T) {
	s := newSupervisor(&Node{cl: &clusterParts{}, cfg: NodeConfig{NodeID: "n1"}})
	s.onState(stageTwoState(cluster.MemberActive, true))
	sentAs := s.incarnations["n2"]
	renewed := stageTwoState(cluster.MemberActive, true)
	renewed.Members[1].Incarnation = sentAs + 1
	s.onState(renewed)
	s.mu.Lock()
	s.reportDoneLocked("n2", sentAs, errors.New("no route"))
	stale := s.unsent["n2"]
	s.reportDoneLocked("n2", sentAs+1, errors.New("no route"))
	current := s.unsent["n2"]
	s.mu.Unlock()
	if stale {
		t.Fatal("a failed report about the replaced life was queued to be sent again")
	}
	if !current {
		t.Fatal("a failed report about the current life was not queued to be sent again")
	}
}

// TestOnStateForgetsTheIncarnationOfAMemberThatLeftTheState keeps the incarnation map the size of
// the member list.
func TestOnStateForgetsTheIncarnationOfAMemberThatLeftTheState(t *testing.T) {
	s := newSupervisor(&Node{cl: &clusterParts{}, cfg: NodeConfig{NodeID: "n1"}})
	s.onState(stageTwoState(cluster.MemberActive, true))
	s.onState(stageTwoState(cluster.MemberActive, false))
	s.mu.Lock()
	_, kept := s.incarnations["n2"]
	s.mu.Unlock()
	if kept {
		t.Fatal("the incarnation of a member that left the state was kept")
	}
}
