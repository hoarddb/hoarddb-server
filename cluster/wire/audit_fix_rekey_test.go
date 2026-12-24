package wire

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
)

// TestAuditFix01BAMemberGivenANewKeyHasItsOldConnectionsClosed: a member whose committed key
// changes is a different process, so the connections the old key holder opened are closed.
func TestAuditFix01BAMemberGivenANewKeyHasItsOldConnectionsClosed(t *testing.T) {
	stateWith := func(state cluster.MemberState, key byte) cluster.ClusterState {
		return cluster.ClusterState{
			Voters:   []string{"n1"},
			Settings: cluster.Settings{DeadMs: 1000, ProbeIntervalMs: 100, ProbeTimeoutMs: 50, ProbeFailures: 3, FailoverMs: 500, HeartbeatMs: 100, StepDownMs: 1000},
			Members: []cluster.Member{
				{ID: "n1", State: cluster.MemberActive, PublicKey: []byte{1}},
				{ID: "n2", State: state, Incarnation: 1, PublicKey: []byte{key}},
			},
		}
	}
	s := newSupervisor(&Node{cl: &clusterParts{net: &peer.Network{}, ctrl: &control.Control{}}, cfg: NodeConfig{NodeID: "n1"}})
	if got := s.noteState(stateWith(cluster.MemberDown, 2)); len(got) != 0 {
		t.Fatalf("first state closed connections of %v, want none", got)
	}
	if got := s.noteState(stateWith(cluster.MemberDown, 2)); len(got) != 0 {
		t.Fatalf("an unchanged key closed connections of %v, want none", got)
	}
	if got := s.noteState(stateWith(cluster.MemberJoining, 3)); !slices.Equal(got, []string{"n2"}) {
		t.Fatalf("n2 re-keyed (replace-node) but the connections closed were %v, want [n2]", got)
	}
}
