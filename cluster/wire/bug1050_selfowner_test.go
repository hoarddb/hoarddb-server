package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAVouchedReadOfThisNodesOwnPairBelowTheAskedVersionIsNotAMiss (BUG-1050): when the asker is the owner
// and its published word is below the version asked, the at-once answer ("not yet") carries no document,
// and that is not a miss of the store: it must come back as the answer, not be refused as a miss the node's
// own pair cannot vouch for. The refusal path would turn a wait the asker handles (vouchWait) into an
// UNAVAILABLE that it does not.
// [BREAK: behind := false in networkDeclarations.ReadVouched]
func TestAVouchedReadOfThisNodesOwnPairBelowTheAskedVersionIsNotAMiss(t *testing.T) {
	owner := newVouchOwner(t)
	refusals := 0
	reader := networkDeclarations{
		self:  owner.node.cfg.NodeID,
		local: NewLocalDeclarationReader(owner.node.kv, owner.node.cfg.NodeID, "").WithVouch(owner.node.pairs, owner.node.topology.Published, nil),
		miss: func(uint16, uint64) *cluster.Error {
			refusals++
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: "this node's pair is not proven current"}
		},
	}
	published := owner.published()
	answer, err := reader.ReadVouched(context.Background(), cluster.Member{ID: owner.node.cfg.NodeID},
		DeclarationRead{DBID: owner.dbID, Slot: owner.slot, EncodedID: owner.encID}, published+5)
	if err != nil {
		t.Fatalf("asked for version %d while published is %d, got the error %v, want the at-once answer", published+5, published, err)
	}
	if answer.Found || answer.Vouched != published {
		t.Fatalf("answer found %v vouched %d, want not found and the published version %d", answer.Found, answer.Vouched, published)
	}
	if refusals != 0 {
		t.Fatalf("the miss check ran %d times for an answer that is below the asked version, want 0", refusals)
	}
}
