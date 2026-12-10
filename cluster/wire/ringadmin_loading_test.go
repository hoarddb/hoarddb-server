package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

type loadingLiveness struct {
	u83Liveness
	stage string
}

func (l loadingLiveness) Loading() string { return l.stage }

// TestDescribeNodeDoesNotSayOKWhileReplayingOrDiverged (review n1): a node that has not loaded
// its log, or that refused a committed entry, serves no client frame, so describe_node must not
// say serving ok, on one member or on four, and diverged wins over replaying. Break: drop the
// Loading case from describeNode.
func TestDescribeNodeDoesNotSayOKWhileReplayingOrDiverged(t *testing.T) {
	for _, members := range [][]string{{"node-a"}, {"node-a", "node-b", "node-c", "node-d"}} {
		state := u83State(cluster.MemberActive, members...)
		for stage, want := range map[string]string{ServingReplaying: ServingReplaying, ServingDiverged: ServingDiverged, "": ServingOK} {
			node := u83Fake(state, u83Liveness{"node-a", true})
			node.live = loadingLiveness{u83Liveness{"node-a", true}, stage}
			if got := node.describeNode(RingNodeFacts{Version: "v", StartedAt: time.Now()}); got.Serving != want {
				t.Errorf("%d members, loading %q: serving %q, want %q", len(members), stage, got.Serving, want)
			}
		}
	}
	if err := checkAdminNode(&RingAdminNode{NodeID: "n", Version: "v", DefaultRF: 1, Serving: ServingReplaying}); err != nil {
		t.Errorf("a replaying reply is refused by the check: %v", err)
	}
}

// TestDescribeNodeSaysNoQuorumWhileALoadingMemberKnowsNoLeader (BUG-1066): a member restarted
// with the other voters down knows no leader, so its log cannot finish applying and it is not
// replaying in the sense the CLI reports ("it finishes by itself"). describe_node must report the
// no-quorum state instead. Diverged still wins, a loading member with a leader keeps the replay
// value, and a one-member group needs no quorum, so it keeps it too. Break: let the loading stage
// win over a missing leader.
func TestDescribeNodeSaysNoQuorumWhileALoadingMemberKnowsNoLeader(t *testing.T) {
	four := u83State(cluster.MemberActive, "node-a", "node-b", "node-c", "node-d")
	for _, tc := range []struct {
		name  string
		state cluster.ClusterState
		live  u83Liveness
		stage string
		want  string
	}{
		{"loading, no leader, four members", four, u83Liveness{"", true}, ServingReplaying, ServingNoQuorum},
		{"loading, no leader, one member", u83State(cluster.MemberActive, "node-a"), u83Liveness{"", true}, ServingReplaying, ServingReplaying},
		{"loading with a leader", four, u83Liveness{"node-b", true}, ServingReplaying, ServingReplaying},
		{"diverged with no leader", four, u83Liveness{"", true}, ServingDiverged, ServingDiverged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := u83Fake(tc.state, tc.live)
			node.live = loadingLiveness{tc.live, tc.stage}
			if got := node.describeNode(RingNodeFacts{Version: "v", StartedAt: time.Now()}).Serving; got != tc.want {
				t.Errorf("serving = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDescribeNodeKeepsItsServingWordWhileTheNodeDrains: a node whose writer refuses new writes for a
// clean stop still reports a serving word every released client decodes, because a client refuses a word
// it does not know and the CLI's status, banner and member checks would stop working during a stop.
// [BREAK: describeNode reports a new word while the writer refuses].
func TestDescribeNodeKeepsItsServingWordWhileTheNodeDrains(t *testing.T) {
	node := u83Fake(u83State(cluster.MemberActive, "node-a", "node-b", "node-c"), u83Liveness{"node-b", true})
	node.writer = NewWriter(WriterConfig{})
	node.writer.BeginRefusing()
	reply := node.describeNode(RingNodeFacts{Version: "v", StartedAt: time.Now()})
	if reply.Serving != ServingOK {
		t.Errorf("serving %q while the writer refuses, want %q", reply.Serving, ServingOK)
	}
}
