package harness_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestASampleOfAStalledNodeWaitsForNoOtherNode is the hang of BUG-1263 without its schedule. The ledger's
// sample runs on the goroutine that applies the schedule's steps, so a sample that waits for a stalled node
// waits for an unstall that only the same goroutine can apply. The stalled node here has never read the
// bucket's declaration, so any lookup of the bucket through it has to ask the declaration's holder. The
// sample must end while the node is still stalled, and must hold every node's position.
func TestASampleOfAStalledNodeWaitsForNoOtherNode(t *testing.T) {
	c := ledgerSetup(t, 2, scheduleClusterOptions())
	leader := c.AwaitLeader(10 * time.Second)
	// placing names the member that holds a bucket's declaration. The system bucket's own declaration is
	// compiled in, so asking warms no cache.
	placing := func(bucket string) string {
		holder, _, err := c.Node(leader).Owner(proofCtx(t), proofDB, "_buckets", bucket)
		if err != nil {
			t.Fatalf("placing the declaration of %s: %v", bucket, err)
		}
		return holder
	}
	holder, cold := placing(ledgerBucket), ""
	for _, id := range c.IDs() {
		if id != holder && id != leader {
			cold = id
		}
	}
	// The cold member reads another declaration of the same holder first, so its connection to the holder is
	// open: a write on an open connection is what a stall holds, where a dial would end at its deadline.
	if _, _, err := c.Node(cold).Owner(proofCtx(t), proofDB, ledgerBucket, "c1-0"); err != nil {
		t.Fatalf("reading the declaration of %s through %s: %v", ledgerBucket, cold, err)
	}
	coldBucket := ""
	for i := 0; coldBucket == ""; i++ {
		if name := fmt.Sprintf("Unread%d", i); placing(name) == holder {
			coldBucket = name
		}
	}
	if err := ledgerRetrySetup(c, func() error {
		_, err := c.Node(leader).CreateBucket(proofCtx(t), proofDB, coldBucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "seq", Type: "int"})
		return err
	}); err != nil {
		t.Fatalf("creating the bucket %s: %v", coldBucket, err)
	}
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: coldBucket, ProbeID: "c1-0"})

	c.Stall(cold, true)
	defer c.Stall(cold, false) // a stalled node cannot close
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		l.Note(c, "while "+cold+" is stalled")
	}()
	select {
	case <-sampled:
	case <-time.After(20 * time.Second):
		c.Stall(cold, false)
		<-sampled
		t.Fatalf("the sample did not end in 20s while %s was stalled and ended once it was not: a schedule step that samples would wait for good for the unstall step after it", cold)
	}
	positions := l.Events()[0].Positions
	for _, id := range c.IDs() {
		if _, ok := positions[id]; !ok {
			t.Errorf("the sample has no position for %s (stalled: %s); it holds %v", id, cold, positions)
		}
	}
}
