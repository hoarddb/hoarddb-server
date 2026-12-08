package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestRingWriteReplyCarriesTheOwnerOfAForwardedWrite: BUG-1001. Every write class but insert
// builds its reply here from the WriteAnswer, whose ServedBy names the owner a forwarded write
// was ordered by and is empty when this node ordered it. [BREAK: ringWriteReply drops ServedBy]
func TestRingWriteReplyCarriesTheOwnerOfAForwardedWrite(t *testing.T) {
	forwarded, err := ringWriteReply(WriteAnswer{Outcome: machine.OutcomeAppliedDegraded, CopiesConfirmed: 1, ServedBy: "n2"}, nil)
	if err != nil || forwarded.ServedBy != "n2" {
		t.Errorf("the reply of a write n2 ordered says served_by %q (err %v), want n2", forwarded.ServedBy, err)
	}
	local, err := ringWriteReply(WriteAnswer{Outcome: machine.OutcomeApplied, CopiesConfirmed: 2}, nil)
	if err != nil || local.ServedBy != "" {
		t.Errorf("the reply of a write this node ordered carries served_by %q (err %v) before the handler stamps it, want empty", local.ServedBy, err)
	}
}
