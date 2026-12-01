package server

import (
	"strings"
	"testing"
)

// Dispatch 6, step 6.5: ownership that moved under a write, and what it
// stranded (spec §19.3.7, §19.3.12; T-102).

// TestAStretchExaminedBeforeOwnershipMovedIsStillCountedAfter: a replay that
// reads a stretch of the log while this node still owns the bucket finds
// nothing stranded in it; if its ship is then refused (an epoch refusal during
// a join) the next replay, after the adoption, finds entries of that stretch
// stranded and must count them. Only stranded sequences are counted, never a
// stretch merely read. Guard: marking the whole examined range counted — the
// second call then answered 1 for the verifier's case, not 2.
func TestAStretchExaminedBeforeOwnershipMovedIsStillCountedAfter(t *testing.T) {
	var ledger strandedLedger
	if got := ledger.count(nil, 0); got != 0 {
		t.Fatalf("a replay that stranded nothing counted %d", got)
	}
	if got := ledger.count([]uint64{150, 220}, 0); got != 2 {
		t.Errorf("entries 150 and 220, stranded after a replay had read 101 to 200 while this node owned the bucket, counted %d; want 2", got)
	}
	if got := ledger.count([]uint64{150, 220}, 0); got != 0 {
		t.Errorf("the same two stranded entries counted again (%d) by a later replay; each is counted once", got)
	}
	if total := ledger.total.Load(); total != 2 {
		t.Errorf("the ledger's total is %d, want 2", total)
	}
}

// TestTheStrandedLedgerStaysBoundedAcrossResets: every stream reset replays
// and calls count. The ledger holds only stranded sequences, merged where they
// are adjacent, and forgets those below the log's first sequence, which no
// replay can read again. Guard: a range per examined stretch, never pruned.
func TestTheStrandedLedgerStaysBoundedAcrossResets(t *testing.T) {
	var ledger strandedLedger
	for reset := uint64(0); reset < 10_000; reset++ {
		ledger.count([]uint64{500, 501, 502}, 1)
	}
	if got := len(ledger.counted); got != 1 {
		t.Errorf("after 10,000 replays over the same three adjacent stranded entries the ledger holds %d ranges, want 1", got)
	}
	// The log is pruned past the stranded entries: what lies below its first
	// sequence is forgotten.
	ledger.count([]uint64{2500}, 2000)
	if got := len(ledger.counted); got != 1 || ledger.counted[0] != (seqRange{first: 2500, last: 2500}) {
		t.Errorf("after the log was pruned to 2000 the ledger holds %v, want only [2500, 2500]", ledger.counted)
	}
	if total := ledger.total.Load(); total != 4 {
		t.Errorf("the ledger's total is %d, want 4", total)
	}
}

// TestTheOwnershipMovedMessageMakesNoClaimAboutReplication: since BUG-0528 a
// ceded owner queues a data write for the members the sender's rule addresses
// it to, so the old sentence "stored on this node only ... will not be
// replicated from here" was false. The message must name the bucket, say the
// outcome is unknown, give the only correct instruction (read it back, then
// retry if it is missing), and claim neither delivery nor non-delivery: a
// create or a drop is not delivered. Guard: the old sentence, whose reason is
// wrong for every path — a developer treats a write that was replicated as an
// unreplicated copy and escalates, or retries a non-idempotent write without
// reading back first.
func TestTheOwnershipMovedMessageMakesNoClaimAboutReplication(t *testing.T) {
	message := ownershipMovedErr(testDatabase, "users").Error()
	if !strings.Contains(message, testDatabase+".users") {
		t.Errorf("the ownership-moved message does not name %s.users: %q", testDatabase, message)
	}
	if !strings.Contains(message, "outcome is unknown") {
		t.Errorf("the ownership-moved message does not say the outcome is unknown: %q", message)
	}
	if !strings.Contains(message, "Read it back, then retry if it is missing") {
		t.Errorf("the ownership-moved message does not give the read-back-then-retry instruction: %q", message)
	}
	for _, claim := range []string{"this node only", "will not be replicated"} {
		if strings.Contains(message, claim) {
			t.Errorf("the ownership-moved message still claims %q, false for a data write a ceded owner delivers: %q", claim, message)
		}
	}
}
