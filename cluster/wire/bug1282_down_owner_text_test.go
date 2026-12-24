package wire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// bug1282DownOwner is N, the only copy of a slot at replication factor 1, after a commit took N
// itself down: N holds the slot as if it were handing it over, and nobody took it.
func bug1282DownOwner(t *testing.T) (*u33Node, uint16) {
	t.Helper()
	up, down := u33State(1, 1, u33Active("S", "X", "N")), u33State(2, 1, []cluster.Member{
		u33Member("S", cluster.MemberActive), u33Member("X", cluster.MemberActive), u33Member("N", cluster.MemberDown)})
	slot := u33Moved(t, up, down, 1, "N", "")[0]
	node := newU33Node("N")
	node.h.OnEpoch(up)
	node.h.OnEpoch(down)
	if hold := node.h.pairs[pairKey{slot, u33DB}].barrier; hold.Hold != machine.HoldSending || hold.Peer != "" {
		t.Fatalf("SCENARIO NOT REACHED: hold %d toward %q, want the sending hold toward nobody", hold.Hold, hold.Peer)
	}
	return node, slot
}

// TestAMemberCommittedDownDoesNotBlameAPreviousOwner is BUG-1282: a member committed down that is
// the slot's only copy waits for the leader to make it active again. There is no previous owner and
// no new one, so none of its texts may send the developer to look for either.
func TestAMemberCommittedDownDoesNotBlameAPreviousOwner(t *testing.T) {
	for name, c := range map[string]struct {
		read    bool
		nothing string
	}{"read": {true, "Nothing was returned."}, "write": {false, "Nothing was written."}} {
		t.Run("a parked "+name+" past its deadline", func(t *testing.T) {
			node, slot := bug1282DownOwner(t)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			text := u57refusal(t, u33Result(t, u33Park(node, ctx, HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{1}, Read: c.read})).err)
			for _, want := range []string{"still lists N as down", "Run 'nodes'", c.nothing} {
				if !strings.Contains(text, want) {
					t.Errorf("the refusal lacks %q: %s", want, text)
				}
			}
			if strings.Contains(text, "previous owner") {
				t.Errorf("the refusal names a previous owner, and there is none: %s", text)
			}
		})
	}
	t.Run("the cause of a held write", func(t *testing.T) {
		node, slot := bug1282DownOwner(t)
		if cause := node.h.HoldCause(slot, u33DB); !strings.Contains(cause, "lists it as down") || strings.Contains(cause, "handoff") {
			t.Errorf("the cause does not say that this node is listed as down: %q", cause)
		}
	})
	t.Run("the log line", func(t *testing.T) {
		node, slot := bug1282DownOwner(t)
		if reason := heldReason(node.h.pairs[pairKey{slot, u33DB}]); strings.Contains(reason, "new owner") {
			t.Errorf("the log line waits for a new owner, and there is none: %q", reason)
		}
	})
}

// TestAHandoffToALiveOwnerKeepsItsText is the other side of BUG-1282: a slot that did move names
// the member that has it.
func TestAHandoffToALiveOwnerKeepsItsText(t *testing.T) {
	node, slots := u33Sending(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	text := u57refusal(t, u33Result(t, u33Park(node, ctx, HeldRequest{Slot: slots[0], DB: u33DB, RequestID: [16]byte{1}, Body: []byte("w")})).err)
	if !strings.Contains(text, "moved to ") || strings.Contains(text, "as down") {
		t.Errorf("a slot that moved to a live member is refused with: %s", text)
	}
	if cause := node.h.HoldCause(slots[0], u33DB); cause != handoffHoldCause {
		t.Errorf("the cause of a real handoff is %q, want %q", cause, handoffHoldCause)
	}
	if reason := heldReason(node.h.pairs[pairKey{slots[0], u33DB}]); !strings.Contains(reason, "new owner") {
		t.Errorf("the log line of a real handoff is %q", reason)
	}
}
