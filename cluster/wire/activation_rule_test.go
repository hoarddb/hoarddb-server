package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The activation rule. A renewal round runs on the
// lease settings the supervisor last noted, which can predate a change of this node's own row
// between serving (active or leaving) and not serving. When the round's event is applied, the
// round renews nothing if (i) its settings predate the latest such change the state machine
// applied (ownChangeSeq), or (ii) its settings show this node not serving while the applied state
// shows it serving. Moves that leave this node's own row alone cost nothing.

// activationRow is one round of the rule: the round's settings and the applied state it meets.
type activationRow struct {
	name    string
	cfg     func(machine.LeaseConfig) machine.LeaseConfig
	applied leaseApplied
	renews  bool
}

func TestALeaseRoundFromBeforeThisNodesActivationRenewsNothing(t *testing.T) {
	rows := []activationRow{
		{name: "(i) settings below ownChangeSeq",
			cfg:     func(c machine.LeaseConfig) machine.LeaseConfig { c.StateSeq, c.Serving = 10, true; return c },
			applied: leaseApplied{StateSeq: 12, SelfServing: true, OwnChangeSeq: 11}},
		{name: "(ii) settings not serving, applied state serving",
			cfg:     func(c machine.LeaseConfig) machine.LeaseConfig { c.StateSeq, c.Serving = 12, false; return c },
			applied: leaseApplied{StateSeq: 12, SelfServing: true, OwnChangeSeq: 5}},
		{name: "neither",
			cfg:     func(c machine.LeaseConfig) machine.LeaseConfig { c.StateSeq, c.Serving = 12, true; return c },
			applied: leaseApplied{StateSeq: 12, SelfServing: true, OwnChangeSeq: 11}, renews: true},
		{name: "guard: epoch moves that leave the own row alone",
			cfg:     func(c machine.LeaseConfig) machine.LeaseConfig { c.StateSeq, c.Serving = 12, true; return c },
			applied: leaseApplied{StateSeq: 40, SelfServing: true, OwnChangeSeq: 5}, renews: true},
	}
	for _, role := range []struct {
		name   string
		leader bool
	}{{"leader", true}, {"follower", false}} {
		for _, row := range rows {
			t.Run(role.name+"/"+row.name, func(t *testing.T) {
				s := newStampedRound(role.leader, 100*time.Millisecond)
				cfg := row.cfg(s.cfg)
				s.cfg = cfg
				s.r.config = func() machine.LeaseConfig { return cfg }
				s.r.applied = func() leaseApplied { return row.applied }
				var renewals []LeaseRenewal
				s.r.renewed = func(renewal LeaseRenewal) { renewals = append(renewals, renewal) }
				s.run(10 * time.Millisecond)
				if renewed := len(renewals) > 0; renewed != row.renews {
					t.Fatalf("round on settings at %d (serving %v) against applied %+v: renewed %v, want %v", cfg.StateSeq, cfg.Serving, row.applied, renewed, row.renews)
				}
				if s.script.lease.Behind {
					t.Fatalf("the rule marked the node behind: %+v", s.script.lease)
				}
			})
		}
	}
}

// member is a ClusterState row for the ownChangeSeq rows.
func ownRowState(seq int64, self cluster.MemberState, others ...cluster.Member) cluster.ClusterState {
	members := append([]cluster.Member{{ID: "n1", State: self}}, others...)
	return cluster.ClusterState{StateSeq: seq, Members: members}
}

// TestOwnChangeSeqFollowsTheOwnRowOnly: the apply hook keeps the state_seq of the latest applied
// state in which this node's own row moved between serving and not serving, in either direction.
// A jump in state_seq (a restored snapshot) and the first state a process sees count as changes,
// because the states in between were not seen; another member's change and a database change do not.
func TestOwnChangeSeqFollowsTheOwnRowOnly(t *testing.T) {
	w := ownRowWatch{self: "n1"}
	n2Active := cluster.Member{ID: "n2", State: cluster.MemberActive}
	n2Down := cluster.Member{ID: "n2", State: cluster.MemberDown}
	withDB := ownRowState(7, cluster.MemberActive, n2Down)
	withDB.Databases = []cluster.Database{{ID: 1, Name: "app", RF: 2}}
	steps := []struct {
		what  string
		state cluster.ClusterState
		want  int64
	}{
		{"the first state seen", ownRowState(5, cluster.MemberActive, n2Active), 5},
		{"another member goes down", ownRowState(6, cluster.MemberActive, n2Down), 5},
		{"a database is created", withDB, 5},
		{"active to down", ownRowState(8, cluster.MemberDown, n2Down), 8},
		{"down to active", ownRowState(9, cluster.MemberActive, n2Down), 9},
		{"active to leaving, both serving", ownRowState(10, cluster.MemberLeaving, n2Down), 9},
		{"leaving to joining (a replace)", ownRowState(11, cluster.MemberJoining, n2Down), 11},
		{"joining to active", ownRowState(12, cluster.MemberActive, n2Down), 12},
		{"a refused command, state_seq unchanged", ownRowState(12, cluster.MemberActive, n2Down), 12},
		{"a state_seq jump", ownRowState(20, cluster.MemberActive, n2Down), 20},
		{"another member comes back", ownRowState(21, cluster.MemberActive, n2Active), 20},
		{"a restored snapshot further on", ownRowState(30, cluster.MemberActive, n2Active), 30},
	}
	for _, step := range steps {
		w.observe(step.state)
		if got := w.changeSeq.Load(); got != step.want {
			t.Fatalf("after %s (state_seq %d): ownChangeSeq %d, want %d", step.what, step.state.StateSeq, got, step.want)
		}
	}
}
