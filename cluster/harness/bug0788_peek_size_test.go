package harness_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// outcome reduces a read to what a client sees: how many elements came back, or the refusal text.
func bug0788Outcome(elements int, err error) string {
	var coded *cluster.Error
	if errors.As(err, &coded) {
		return "refused: " + coded.Message
	}
	if err != nil {
		return "failed: " + err.Error()
	}
	return fmt.Sprintf("answered %d elements", elements)
}

// TestAPeekOfTenMiBAnswersTheSameThroughAnyNode (BUG-0788): ten elements of one MiB, peeked
// and read back through a lease, give the same answer or the same refusal at the owner and at
// every other node; the owner used to answer a client with up to 32 MiB and a peer with 8.
func TestAPeekOfTenMiBAnswersTheSameThroughAnyNode(t *testing.T) {
	c := bug0766Cluster(t, harness.Options{})
	const id = "big-1"
	owner, _, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), proofDB, "logs", id)
	if err != nil {
		t.Fatalf("placing %s: %v", id, err)
	}
	ownerNode := c.Node(owner)
	if _, err := ownerNode.Insert(proofCtx(t), proofDB, "logs", bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "big"}}); err != nil {
		t.Fatalf("inserting %s: %v", id, err)
	}
	block := strings.Repeat("x", 1<<20-64)
	for i := 0; i < 10; i++ {
		if err := ownerNode.Push(proofCtx(t), wire.PushRequest{StoreTarget: bug0766Target(id, "Queue"), Element: bson.D{{Key: "item", Value: block}}}); err != nil {
			t.Fatalf("pushing element %d: %v", i, err)
		}
	}
	lease, err := ownerNode.Claim(proofCtx(t), wire.ClaimRequest{StoreTarget: bug0766Target(id, "Queue"), Count: 10})
	if err != nil {
		t.Fatalf("claiming ten messages: %v", err)
	}
	peekOf := func(node *wire.Node) string {
		got, err := node.Peek(proofCtx(t), wire.PeekRequest{StoreTarget: bug0766Target(id, "Queue"), Count: 10})
		return bug0788Outcome(len(got), err)
	}
	leaseOf := func(node *wire.Node) string {
		got, err := node.LeaseElements(proofCtx(t), wire.LeaseElementsRequest{StoreTarget: bug0766Target(id, "Queue"), Lease: lease.ID})
		return bug0788Outcome(len(got.Elements), err)
	}
	wantPeek, wantLease := peekOf(ownerNode), leaseOf(ownerNode)
	for _, through := range c.IDs() {
		if through == owner {
			continue
		}
		if got := peekOf(c.Node(through)); got != wantPeek {
			t.Errorf("peek through %s: %s; at the owner: %s", through, got, wantPeek)
		}
		if got := leaseOf(c.Node(through)); got != wantLease {
			t.Errorf("lease_get through %s: %s; at the owner: %s", through, got, wantLease)
		}
	}
}
