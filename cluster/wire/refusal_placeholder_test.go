package wire

import (
	"regexp"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// refusalPlaceholder is a template token a refusal left unfilled: "<v>", "<n>", "<node>".
var refusalPlaceholder = regexp.MustCompile(`<[a-z_0-9]+>`)

// TestNoRefusalTextLeavesWithAPlaceholder: every code the owner path can raise renders to text
// with no "<name>" token left in it, through the read gate (a dump's catalog and page reads)
// as well as the writer. NO_QUORUM printed "<v> voters (<n> answered)" on the read path
// because only the writer filled those two.
// [BREAK: remove the v and n arguments from ReadGate.refusalFor]
func TestNoRefusalTextLeavesWithAPlaceholder(t *testing.T) {
	gate := NewReadGate(ReadGateConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, Schema: &fakeSchema{}, Clock: fixedClock{}})
	req := ReadRequest{Slot: 7, DBID: 1, BucketID: 2}
	// The codes the read gate raises: the others of refusalConditions (a paused log, a field
	// type, a document that exists) belong to the write path and are filled there.
	for _, code := range []cluster.Code{cluster.CodeNotFound, cluster.CodeNotOwner, cluster.CodeNoQuorum,
		cluster.CodeLeaseLapsed, cluster.CodeSchemaNotCurrent, cluster.CodeDeclUnavailable} {
		condition := refusalConditions[code]
		t.Run(code.String()+" from the read gate", func(t *testing.T) {
			err := gate.refusal(code, req)
			text := u57refusal(t, err)
			if token := refusalPlaceholder.FindString(text); token != "" {
				t.Fatalf("%s (%v) left %s in its text: %q", code, condition, token, text)
			}
		})
	}
}

// votingTopology is a topology that can say how many of its members vote.
type votingTopology struct {
	*fakeTopology
	voters int
}

func (t votingTopology) Voters() int { return t.voters }

// TestTheNoQuorumTextCountsVotersNotMembers: "the cluster's <v> voters" is the number of voters,
// on the read gate and on the writer alike; a witness or a non-voting member is not one.
// [BREAK: print Members() as the voter figure]
func TestTheNoQuorumTextCountsVotersNotMembers(t *testing.T) {
	topology := votingTopology{fakeTopology: &fakeTopology{committed: testEpoch, self: "n1", members: 5}, voters: 3}
	const want = "this node cannot see a majority of the cluster's 3 voters (too few answered), so it refuses reads and writes: " +
		"what it holds may be missing acknowledged writes. Run 'nodes' to see which voters are down, and retry when a majority answers"
	gate := NewReadGate(ReadGateConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}})
	if got := u57refusal(t, gate.refusal(cluster.CodeNoQuorum, ReadRequest{Slot: 7, DBID: 1, BucketID: 2})); got != want {
		t.Errorf("the read gate says %q, want %q", got, want)
	}
	writer := NewWriter(WriterConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}})
	if got := u57refusal(t, writer.refusal(cluster.CodeNoQuorum, WriteRequest{Slot: 7, DBID: 1}, cluster.Position{}, nil)); got != want {
		t.Errorf("the writer says %q, want %q", got, want)
	}
}
