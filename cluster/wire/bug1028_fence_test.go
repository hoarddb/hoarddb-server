package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-1028: a write forwarded to the owner right after a member restarted raced the membership
// change that restart caused. The forwarder chose the owner from the table it had, and the owner,
// one round ahead or behind, either fenced the frame (EPOCH_FENCED, shown to the client as
// STALE_EPOCH) or, at the same epoch as the stamp but not the table, answered NOT_OWNER because a
// forwarded write is never forwarded twice. Both are gone a few milliseconds later, once the two
// apply the same round; the forwarder gave the client the first one it met. It now sends the whole
// write again, re-reading its table, until the two agree or the wait ends.

func racedWriteRefusals() map[string]*cluster.Error {
	return map[string]*cluster.Error{
		"owner fenced the frame": {Code: cluster.CodeStaleEpoch, Message: "the request was forwarded to n1, which is at another epoch than this node"},
		"owner is not the owner": {Code: cluster.CodeNotOwner, Message: "this node does not own slot 7 of database 1 and the write was already forwarded once"},
	}
}

// TestAForwardedWriteThatRacedAMembershipChangeIsSentAgain: the first two sends meet the race and
// the third is answered. [BREAK: drop the resend loop in resendRacedForward]
func TestAForwardedWriteThatRacedAMembershipChangeIsSentAgain(t *testing.T) {
	for name, refusal := range racedWriteRefusals() {
		t.Run(name, func(t *testing.T) {
			sends := 0
			answer, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
				sends++
				if sends <= 2 {
					return WriteAnswer{}, markRacedForward(refusal)
				}
				return WriteAnswer{Deduped: true}, nil
			})
			if err != nil || !answer.Deduped || sends != 3 {
				t.Errorf("after %d sends the write answered %+v, err %v; want the third send's answer and no error", sends, answer, err)
			}
		})
	}
}

// TestAForwardRefusalThatIsNotARaceIsNotSentAgain: a statement that cannot be forwarded at all
// ("connect to <owner> and run it there") is also NOT_OWNER, and waiting does not change it, so
// it must reach the client at once, as the harness's follow of that answer expects.
func TestAForwardRefusalThatIsNotARaceIsNotSentAgain(t *testing.T) {
	refusal := &cluster.Error{Code: cluster.CodeNotOwner, Message: "n2 owns the declaration this statement rewrites. Connect to n2 and run it there"}
	sends := 0
	_, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
		sends++
		return WriteAnswer{}, refusal
	})
	if sends != 1 || !errors.Is(err, refusal) {
		t.Errorf("%d sends, err %v; want one send and the refusal unchanged", sends, err)
	}
}

// TestAForwardThatKeepsRacingEndsWithTheOwnersOwnRefusal: past the wait the client reads the
// refusal itself, not the marker, and the call returns inside the wait's bound.
func TestAForwardThatKeepsRacingEndsWithTheOwnersOwnRefusal(t *testing.T) {
	previous := forwardRaceWait
	forwardRaceWait = 150 * time.Millisecond
	t.Cleanup(func() { forwardRaceWait = previous })
	refusal := racedWriteRefusals()["owner fenced the frame"]
	start := time.Now()
	_, err := resendRacedForward(context.Background(), func() (WriteAnswer, error) {
		return WriteAnswer{}, markRacedForward(refusal)
	})
	var marker *racedForward
	if errors.As(err, &marker) || !errors.Is(err, refusal) {
		t.Errorf("err = %v, want the owner's refusal with the marker removed", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("the resends ran for %s, want them to end near the 150 ms wait", elapsed)
	}
}

// TestAForwardedWriteResendEndsWithItsContext: a client that went away is not waited for.
func TestAForwardedWriteResendEndsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sends := 0
	_, err := resendRacedForward(ctx, func() (WriteAnswer, error) {
		sends++
		return WriteAnswer{}, markRacedForward(racedWriteRefusals()["owner is not the owner"])
	})
	if sends != 1 || err == nil {
		t.Errorf("%d sends, err %v; want one send and the refusal once the caller's context ended", sends, err)
	}
}

// TestOnlyTheRefusalsOfARaceAreMarked: the marker is for STALE_EPOCH and NOT_OWNER from the owner,
// and for nothing else a forwarded write can be refused with.
func TestOnlyTheRefusalsOfARaceAreMarked(t *testing.T) {
	cases := []struct {
		code cluster.Code
		race bool
	}{
		{cluster.CodeStaleEpoch, true},
		{cluster.CodeNotOwner, true},
		{cluster.CodeUnavailable, false},
		{cluster.CodeLeaseLapsed, false},
		{cluster.CodeSchemaNotCurrent, false},
	}
	for _, tc := range cases {
		marked := markRacedForward(&cluster.Error{Code: tc.code, Message: "x"})
		var marker *racedForward
		if got := errors.As(marked, &marker); got != tc.race {
			t.Errorf("code %v marked = %v, want %v", tc.code, got, tc.race)
		}
	}
	if markRacedForward(nil) != nil {
		t.Errorf("a nil error was marked")
	}
}

// fenceTestID is a valid encoded document id for the frames these tests send.
func fenceTestID(t *testing.T) []byte {
	t.Helper()
	encoded, err := store.EncodeComponent("fence-1")
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// TestAFencedForwardRefusalPrintsItsOwnEpochs: the owner's own text for a frame fenced by check 1
// printed "<kind>" and "<e_seen>" as written, because the refusal path filled the placeholders
// only for a lease refusal that was really "behind".
func TestAFencedForwardRefusalPrintsItsOwnEpochs(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	release := s0HoldPasses(node)
	defer release()
	s0Schema(t, node)
	committed := uint64(node.topology.Committed())
	ref, err := node.bucket(context.Background(), u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	op := ref.template()
	op.Class, op.EncID, op.IDValue = cluster.OpInsert, fenceTestID(t), stringValue("fence-1")
	body, err := EncodeForwardWriteBody(WriteRequest{Op: op, RequestID: [16]byte{0x10, 0x28}, Hop: 1})
	if err != nil {
		t.Fatal(err)
	}
	env := transport.Envelope{Slot: 3, DBID: ref.dbID, Epoch: committed + 1}
	reply, err := node.serveForwardWrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite returned a transport error instead of a reply: %v", err)
	}
	_, refused := DecodeForwardWriteReply(reply.Body)
	var coded *cluster.Error
	if !errors.As(refused, &coded) || coded.Code != cluster.CodeEpochFenced {
		t.Fatalf("a frame one epoch ahead was answered %v, want EPOCH_FENCED", refused)
	}
	if strings.ContainsAny(coded.Message, "<>") {
		t.Errorf("the refusal %q has an unexpanded placeholder", coded.Message)
	}
}
