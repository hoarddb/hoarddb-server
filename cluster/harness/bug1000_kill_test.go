package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1000: Cluster.Kill stands for a process that died, and it stops the node with
// Node.Close, which takes a second or more on a loaded host. A write already inside the node
// went on meanwhile: it finished its append, waited out wc_timeout and came back through the
// in-process call as applied_degraded with one copy, an acknowledgement no dead process
// sends. The ledger recorded it, and a row that kills a node with a write in flight was then
// judged on an ack that could not exist.

// TestAKilledNodeAnswersNothing: the owner's write is held in its wait for the copy (the
// copy's acknowledgements cannot reach it, and wc_timeout is long), the owner is killed, and the
// write must come back as an error with nothing in the ledger's acknowledgements.
func TestAKilledNodeAnswersNothing(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{WCTimeout: 2 * time.Second})
	id, owner, copyNode, _ := proofID(t, c, "k1000")
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: proofBucket, ProbeID: id})
	// The copy's acknowledgements travel on connections the copy dials, so cutting its dials to
	// the owner leaves the owner's sends working and its wait for the copy unanswered.
	c.BlockOneWay(copyNode, owner, true)

	type answer struct {
		got wire.Inserted
		err error
	}
	answered := make(chan answer, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		got, err := l.Write(ctx, c, owner, "ada", id)
		answered <- answer{got, err}
	}()
	// sleep-lint:allow the kill must land while the write waits for its blocked copy; the server exposes no signal for 'appended, waiting', and the gap is the fault's timing (wc_timeout is 2 s)
	time.Sleep(200 * time.Millisecond) // the write is appended and waiting for the copy
	c.Kill(owner)
	var got answer
	select {
	case got = <-answered:
	case <-time.After(15 * time.Second):
		t.Fatal("the write in flight at the killed node never returned")
	}
	if got.err == nil {
		t.Errorf("the write in flight at the killed node %s answered %v/%d, want an error: a dead process sends no answer", owner, got.got.Outcome, got.got.CopiesConfirmed)
	}
	for _, ack := range l.Acks() {
		if ack.ID == id {
			t.Errorf("the ledger holds an acknowledgement of %s (%v/%d through %s) from a node that was killed before it answered", id, ack.Outcome, ack.Copies, ack.Via)
		}
	}
}
