package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1037: a write parked in Handoff.HoldWrite whose deadline passes after the pair's owner
// moved to another node is answered NOT_OWNER, which a ring client cannot act on: the entry
// node forwards, and the write was never ordered, so a resend with the same request id is safe.
// It must be UNAVAILABLE with the retry text. A read keeps NOT_OWNER, its routing hint.

// bug1037Parked parks one operation on the old owner A's open HoldSending barrier, whose slot
// the second epoch moves to B, and returns the refusal its caller is handed at the deadline.
func bug1037Parked(t *testing.T, read bool) error {
	t.Helper()
	node, slots := u33Sending(t)
	slot := slots[0]
	done := make(chan u33Held, 1)
	go func() {
		req := HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{0x10, 0x37}, Deadline: 50 * time.Millisecond, Read: read}
		if read {
			release, err := node.h.Hold(context.Background(), req)
			done <- u33Held{release: release, err: err}
			return
		}
		release, _, err := node.h.HoldWrite(context.Background(), req)
		done <- u33Held{release: release, err: err}
	}()
	u33WaitParked(t, node, slot, 1)
	return u33Result(t, done).err
}

// TestParkedWriteOverdueAfterOwnerMovedIsUnavailable: the write's deadline ends while A is
// still sending and B already owns the slot. The write was never ordered, so the client must be
// told to retry, not sent to a node it cannot route to.
func TestParkedWriteOverdueAfterOwnerMovedIsUnavailable(t *testing.T) {
	err := bug1037Parked(t, false)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("a parked write past its deadline: %v, want a *cluster.Error", err)
	}
	if refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("a parked write whose owner moved was refused %v (%q); want UNAVAILABLE, the transient code a client retries", refusal.Code, refusal.Message)
	}
	for _, want := range []string{"moved to B", "Nothing was written", "same request id", "safe"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("refusal %q lacks %q", refusal.Message, want)
		}
	}
}

// TestParkedReadOverdueAfterOwnerMovedStaysNotOwner: the read twin. NOT_OWNER is the routing
// hint a read's caller uses, and BUG-0764's path must not change. [GUARD: passes before and after]
func TestParkedReadOverdueAfterOwnerMovedStaysNotOwner(t *testing.T) {
	err := bug1037Parked(t, true)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("a parked read past its deadline: %v, want a *cluster.Error", err)
	}
	if refusal.Code != cluster.CodeNotOwner {
		t.Fatalf("a parked read whose owner moved was refused %v (%q); want NOT_OWNER", refusal.Code, refusal.Message)
	}
	for _, want := range []string{"moved to B", "Nothing was returned"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("refusal %q lacks %q", refusal.Message, want)
		}
	}
}
