package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestBug1050AStalePublishedOwnerWithAFoldedTableAndNoPendingTableIsNotVouchedFor (BUG-1050): an owner
// whose published word is below the committed version, holding a declaration with no pending table. The
// state is expected only after a restart. A read asking for the committed version must not be
// vouched for, and an alter must not be ordered on the stale word.
func TestBug1050AStalePublishedOwnerWithAFoldedTableAndNoPendingTableIsNotVouchedFor(t *testing.T) {
	owner := newVouchOwner(t)
	committed := owner.node.topology.CommittedSchema(owner.dbID)
	stale := committed - 1
	if stale < 0 {
		t.Fatalf("PRECONDITION NOT REACHED: the database is at schema_version %d, the probe needs one below it", committed)
	}
	staleWord := &cluster.BumpApplier{}
	staleWord.Stage(owner.dbID, stale)
	owner.node.topology.bumps = staleWord
	if got := owner.published(); got != stale {
		t.Fatalf("PRECONDITION NOT REACHED: the owner publishes %d, want the stale %d", got, stale)
	}
	before := owner.serve(false, 0)
	if !before.found {
		t.Fatal("PRECONDITION NOT REACHED: the declaration is not stored")
	}

	answer := owner.serve(true, committed)
	if answer.err != nil || answer.found || answer.vouched != stale {
		t.Fatalf("the stale owner answered a read at committed version %d with found %v, vouched %d, err %v; want a miss vouched at its own %d, below what was asked",
			committed, answer.found, answer.vouched, answer.err, stale)
	}

	attempt, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rig := &u40Rig{t: t, node: owner.node, dbID: owner.dbID}
	config := owner.node.alterer.cfg
	config.Sender = nodeSender{node: owner.node}
	_, err := NewAlterBucket(config).Run(attempt, rig.dbID, "User", u40Add("Email", "string"))
	if err == nil {
		t.Fatalf("an alter was acknowledged by an owner that publishes %d while the cluster is at %d", stale, committed)
	}
	t.Logf("the alter was refused: %v", err)
	after := owner.serve(false, 0)
	if len(after.stored) != len(before.stored) {
		t.Fatalf("the stale owner's declaration changed from %d to %d fields: an alter was ordered on a stale word", len(before.stored), len(after.stored))
	}
}
