package harness_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestSeedingStatusIsEmptyWhenEverySlotIsReady: on a settled cluster no node lists a row, and
// the view is the node's own (a retry of a ready pair is refused by naming it ready, where the
// NoSeeding value says absent). [BREAK: in seedview_node.go Status drop the ready filter]
func TestSeedingStatusIsEmptyWhenEverySlotIsReady(t *testing.T) {
	c := proofSetup(t, harness.Options{NoDetection: true})
	seed, owner, copyNode, _ := proofID(t, c, "statusready")
	slot, _ := gateSeededPair(t, c, seed, owner, copyNode)
	for _, id := range c.IDs() {
		if rows := c.Node(id).SeedingView().Status(); len(rows) != 0 {
			t.Errorf("%s lists %d seeding rows on a settled cluster: %+v", id, len(rows), rows)
		}
	}
	err := c.Node(copyNode).SeedingView().Retry(proofCtx(t), proofDB, int(slot))
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeSeedNotHeld || !strings.Contains(refusal.Message, "is ready on this node") {
		t.Fatalf("retry of a ready pair = %v, want SEED_NOT_HELD naming it ready", err)
	}
}
