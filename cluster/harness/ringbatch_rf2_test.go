package harness_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestARingBatchToAnRF2DatabaseKeepsTheLockedPathOneAfterAnother: [GUARD the pipelined group is RF 1 only;
// passes on the base too]. A frame of eight upserts of one document of an RF 2 database is sent to the
// document's owner, whose copy appends slowly. On the locked path each write waits for its copy's
// acknowledgement before the next starts, so the copy receives and acknowledges the frame's records one per
// call: the owner's WRITE calls and the copy's acknowledgement calls each carry one record (writes that
// overlapped would reach the slow copy together and share a call). Every write is applied, the positions
// rise in request order, and the document holds the last write's name.
func TestARingBatchToAnRF2DatabaseKeepsTheLockedPathOneAfterAnother(t *testing.T) {
	c := proofSetup(t, harness.Options{})
	c.AwaitConverged(10 * time.Second)
	const docID = "rf2-batch"
	owner, _, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), proofDB, proofBucket, docID)
	if err != nil {
		t.Fatalf("placing %s: %v", docID, err)
	}
	bc := newBatchClient(t, c, owner)
	// One write first, so the copy set is open and the frame below meets a serving pair.
	if warm := bc.send([16]byte{0xB3, 1}, []cluster.Op{bc.upsert(docID)}); warm.Outcome != "ok" {
		t.Fatalf("warm-up answered %q: %+v", warm.Outcome, warm.Answers[0].Error)
	}
	var copyID string
	for _, id := range c.IDs() {
		if id == owner {
			continue
		}
		if _, found, err := c.Node(id).LocalDocument(proofCtx(t), proofDB, proofBucket, docID); err == nil && found {
			copyID = id
		}
	}
	if copyID == "" {
		t.Fatalf("no node other than the owner %s holds %s after an RF 2 write", owner, docID)
	}

	const n = 8
	names := make([]string, n)
	ops := make([]cluster.Op, n)
	for i := range n {
		names[i] = fmt.Sprintf("name-%d", i)
		op := bc.upsert(docID)
		value := append([]byte{0x02, byte(len(names[i]) + 1), 0, 0, 0}, append([]byte(names[i]), 0)...)
		op.Fields[0].Value = value
		ops[i] = op
	}
	c.SlowDisk(copyID, 20*time.Millisecond)
	t.Cleanup(func() { c.SlowDisk(copyID, 0) })
	ownerBefore, copyBefore := c.StreamCounts(owner), c.StreamCounts(copyID)
	reply := bc.send([16]byte{0xB3, 2}, ops)
	c.SlowDisk(copyID, 0)
	ownerAfter, copyAfter := c.StreamCounts(owner), c.StreamCounts(copyID)
	if reply.Outcome != "ok" {
		t.Fatalf("outcome %q: %+v", reply.Outcome, reply.Answers)
	}
	for i, answer := range reply.Answers {
		if answer.Reply == nil || answer.Reply.WriteOutcome != "applied" || answer.Reply.Position == nil {
			t.Fatalf("write %d = %+v, want applied with a position", i, answer)
		}
		if i > 0 && !reply.Answers[i-1].Reply.Position.Less(*answer.Reply.Position) {
			t.Fatalf("write %d at %v is not after write %d at %v: the frame's writes were not ordered in request order",
				i, *answer.Reply.Position, i-1, *reply.Answers[i-1].Reply.Position)
		}
	}
	writeCalls, writeEntries := ownerAfter.WriteCalls-ownerBefore.WriteCalls, ownerAfter.WriteEntries-ownerBefore.WriteEntries
	ackCalls, ackEntries := copyAfter.AckCalls-copyBefore.AckCalls, copyAfter.AckEntries-copyBefore.AckEntries
	t.Logf("owner %s: %d batched WRITE calls carrying %d records; copy %s: %d ack calls carrying %d acks", owner, writeCalls, writeEntries, copyID, ackCalls, ackEntries)
	if writeEntries != writeCalls || ackEntries != ackCalls {
		t.Fatalf("a call carried more than one of the frame's records (WRITE %d calls / %d records, acks %d calls / %d acks): the RF 2 writes overlapped",
			writeCalls, writeEntries, ackCalls, ackEntries)
	}
	if ackEntries < n {
		t.Fatalf("the copy acknowledged %d records, want at least the frame's %d", ackEntries, n)
	}
	doc, found, err := c.Node(owner).LocalDocument(proofCtx(t), proofDB, proofBucket, docID)
	if err != nil || !found {
		t.Fatalf("the owner does not hold %s: found %v err %v", docID, found, err)
	}
	if stored := doc.Fields[bc.nameID]; !bytes.Contains(stored, []byte(names[n-1])) {
		t.Fatalf("the document's name is %q, want the last write's %s", stored, names[n-1])
	}
}
