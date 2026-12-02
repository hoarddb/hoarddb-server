package harness_test

import (
	"testing"
)

// TestARingWriteThroughANonOwnerNamesTheOwnerThatOrderedIt: BUG-1001. served_by is the id of the
// node that ordered the write, and a forwarded write's answer is relayed with it naming the
// owner. The ring handler stamped its own node id on every write, so a client, and the fault
// audit's loss set, took the entry node for the node that holds a degraded write. [BREAK:
// ringServer.execute stamps the entry node's id]
func TestARingWriteThroughANonOwnerNamesTheOwnerThatOrderedIt(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	for range 12 {
		if _, err := audit.Write(ctx, c, "n1", "no fault"); err != nil {
			t.Fatalf("an audit write through the ring entry of n1: %v", err)
		}
	}
	forwarded := 0
	for _, ack := range audit.Acks() {
		owner, _, err := c.Node("n1").Owner(ctx, proofDB, ledgerBucket, ack.ID)
		if err != nil {
			t.Fatalf("placing %s: %v", ack.ID, err)
		}
		if owner != "n1" {
			forwarded++
		}
		if ack.ServedBy != owner {
			t.Errorf("%s is owned by %s and the reply through n1 says served_by %q, want the owner that ordered it", ack.ID, owner, ack.ServedBy)
		}
	}
	if forwarded == 0 {
		t.Fatalf("none of the 12 keys is owned by another node than n1: the test judged no forwarded write")
	}
}
