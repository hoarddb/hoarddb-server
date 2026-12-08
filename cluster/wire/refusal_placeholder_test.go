package wire

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// refusalPlaceholder is a template token a refusal left unfilled: "<v>", "<n>", "<node>".
var refusalPlaceholder = regexp.MustCompile(`<[a-z_0-9]+>`)

// TestNoRefusalTextLeavesWithAPlaceholder: every code the owner path can raise renders to text
// with no "<name>" token left in it, through the read gate (a dump's catalog and page reads)
// as well as the writer. NO_QUORUM printed "<v> voters (<n> answered)" on the read path
// because only the writer filled those two; BUCKET_DROPPING then printed a raw "<n>" on both
// paths once the NO_QUORUM filler stopped setting it (BUG-1016).
// [BREAK: remove the v and age arguments from ReadGate.refusalFor]
func TestNoRefusalTextLeavesWithAPlaceholder(t *testing.T) {
	gate := NewReadGate(ReadGateConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, Schema: &fakeSchema{}, Clock: fixedClock{}})
	req := ReadRequest{Slot: 7, DBID: 1, BucketID: 2}
	// The codes the read gate raises: the others of refusalConditions (a paused log, a field
	// type, a document that exists) belong to the write path and are filled there.
	gateCodes := []cluster.Code{cluster.CodeNotFound, cluster.CodeNotOwner, cluster.CodeNoQuorum,
		cluster.CodeLeaseLapsed, cluster.CodeSchemaNotCurrent, cluster.CodeBucketDropping,
		cluster.CodeDeclUnavailable}
	for _, code := range gateCodes {
		condition := refusalConditions[code]
		t.Run(code.String()+" from the read gate", func(t *testing.T) {
			err := gate.refusal(code, req)
			text := u57refusal(t, err)
			if token := refusalPlaceholder.FindString(text); token != "" {
				t.Fatalf("%s (%v) left %s in its text: %q", code, condition, token, text)
			}
		})
	}
	// The same codes refused by the writer: a write to a dropping bucket is the path a developer
	// hits first, and it fills the text from its own arguments. NOT_OWNER is left out: the writer
	// holds ids, not names, so a fresh request's NOT_OWNER names its owner only when the peer is
	// behind (seen != 0) and keeps a visible placeholder otherwise, by design.
	writer := NewWriter(WriterConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, Schema: &fakeSchema{}, Clock: fixedClock{}})
	for _, code := range gateCodes {
		if code == cluster.CodeNotOwner {
			continue
		}
		condition := refusalConditions[code]
		t.Run(code.String()+" from the writer", func(t *testing.T) {
			err := writer.refusal(code, WriteRequest{Slot: 7, DBID: 1}, cluster.Position{}, nil)
			text := u57refusal(t, err)
			if token := refusalPlaceholder.FindString(text); token != "" {
				t.Fatalf("%s (%v) left %s in its text: %q", code, condition, token, text)
			}
		})
	}
}

// TestTheBucketDroppingTextSaysTheSweepIsInProgress: the refusal is raised from the drop's
// state bit, which carries no sweep count, so the text says the sweep is in progress instead of
// printing a placeholder or a figure the node never had (BUG-1016). A dropping bucket is
// refused on both paths.
// [BREAK: print "(<n> of 8192 slots swept)" again]
func TestTheBucketDroppingTextSaysTheSweepIsInProgress(t *testing.T) {
	const sweep = `is being dropped: its slots are being swept, and a dropping bucket accepts no reads or writes`
	const fixLine = `the name is free when the sweep finishes and the declaration is deleted`
	gate := NewReadGate(ReadGateConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, Schema: &fakeSchema{}, Clock: fixedClock{}})
	writer := NewWriter(WriterConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, Schema: &fakeSchema{}, Clock: fixedClock{}})
	gateText := u57refusal(t, gate.refusal(cluster.CodeBucketDropping, ReadRequest{Slot: 7, DBID: 1, BucketID: 2}))
	writeText := u57refusal(t, writer.refusal(cluster.CodeBucketDropping, WriteRequest{Slot: 7, DBID: 1}, cluster.Position{}, nil))
	for path, text := range map[string]string{"the read gate": gateText, "the writer": writeText} {
		if !strings.Contains(text, sweep) || !strings.Contains(text, fixLine) {
			t.Errorf("%s says %q, want it to say %q and to keep %q", path, text, sweep, fixLine)
		}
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
	lease := agedLease{age: 412 * time.Millisecond, bound: 300 * time.Millisecond}
	const want = "this node cannot see a majority of the cluster's 3 voters (its last confirmed majority round was " +
		"412 ms ago, and the bound is 300 ms), so it refuses reads and writes: " +
		"what it holds may be missing acknowledged writes. Run 'nodes' to see which voters are down, and retry when a majority answers"
	gate := NewReadGate(ReadGateConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}, Lease: lease})
	if got := u57refusal(t, gate.refusal(cluster.CodeNoQuorum, ReadRequest{Slot: 7, DBID: 1, BucketID: 2})); got != want {
		t.Errorf("the read gate says %q, want %q", got, want)
	}
	writer := NewWriter(WriterConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}, Lease: lease})
	if got := u57refusal(t, writer.refusal(cluster.CodeNoQuorum, WriteRequest{Slot: 7, DBID: 1}, cluster.Position{}, nil)); got != want {
		t.Errorf("the writer says %q, want %q", got, want)
	}
}

// agedLease is a lease that knows how long ago it last confirmed a voter majority, the way the
// node's controlLease does.
type agedLease struct {
	age, bound time.Duration
}

func (l agedLease) Serve(machine.ServeCheck) machine.LeaseDecision { return machine.LeaseDecision{} }

func (l agedLease) QuorumLost() bool { return true }

func (l agedLease) QuorumAge() (time.Duration, time.Duration, bool) { return l.age, l.bound, true }

// TestTheNoQuorumTextNamesTheAgeOfTheLastRound: the refusal fires because the last confirmed
// majority round is older than the bound, so the text says how old it is; "too few answered"
// named a count the node never had, and an operator reads it as a voter that is down (BUG-1016).
// [BREAK: print "too few answered" for the age]
func TestTheNoQuorumTextNamesTheAgeOfTheLastRound(t *testing.T) {
	topology := votingTopology{fakeTopology: &fakeTopology{committed: testEpoch, self: "n1", members: 3}, voters: 3}
	lease := agedLease{age: 412 * time.Millisecond, bound: 300 * time.Millisecond}
	const want = "this node cannot see a majority of the cluster's 3 voters (its last confirmed majority round was " +
		"412 ms ago, and the bound is 300 ms), so it refuses reads and writes: what it holds may be missing " +
		"acknowledged writes. Run 'nodes' to see which voters are down, and retry when a majority answers"
	gate := NewReadGate(ReadGateConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}, Lease: lease})
	if got := u57refusal(t, gate.refusal(cluster.CodeNoQuorum, ReadRequest{Slot: 7, DBID: 1, BucketID: 2})); got != want {
		t.Errorf("the read gate says %q, want %q", got, want)
	}
	writer := NewWriter(WriterConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}, Lease: lease})
	if got := u57refusal(t, writer.refusal(cluster.CodeNoQuorum, WriteRequest{Slot: 7, DBID: 1}, cluster.Position{}, nil)); got != want {
		t.Errorf("the writer says %q, want %q", got, want)
	}
}
