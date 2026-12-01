package wire

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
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
			s := newSupervisor(&Node{cl: &clusterParts{}, cfg: NodeConfig{NodeID: "n1"}})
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
