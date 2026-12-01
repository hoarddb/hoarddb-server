package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// The third security pass's proofs of concept of 2026-11-24, kept under their names with the
// fixed behaviour as the assertions.

// TestSec3RemovedMemberPrefixPushOpensTheRaftChannel: [S2-1, owner ruling 2026-11-24 fail closed: a
// member the cluster removed still holds a genuine ledger prefix that names it, and pushes it first
// to a fresh joiner started with the right --cluster-identity. Nothing conflicts, so the joiner
// believes it and its Raft channel takes the removed member, which then replicates the state it last
// held. That state does not commit the joiner's own row under the joiner's key, so the joiner must
// not follow it: it stays receptive, the genuine leader's push is still judged (here it continues
// the removed member's prefix, so it is taken), and from then on the removed key is believed
// nowhere]. Red while the first applied entry or snapshot ends the receptive window.
func TestSec3RemovedMemberPrefixPushOpensTheRaftChannel(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive) // n2 never votes
	withN2 := leader.State()
	if _, err := proposeRemoval(leader, "n2"); err != nil {
		t.Fatalf("remove n2: %v", err)
	}
	joiner := joinerAt(t, t.TempDir(), "n3", withN2.AnchorKeyID())
	removedKey := KeyID(trustPublic("n2"))
	if err := joiner.AcceptPushedLedger("n2", removedKey, withN2.TrustLedger()); err != nil {
		t.Fatalf("setup: the removed member's prefix, pushed first, was refused: %v", err)
	}
	// n2 is on the joiner's Raft channel now, and sends the state it last held as a snapshot.
	raw, err := EncodeSnapshot(withN2)
	if err != nil {
		t.Fatalf("encode the removed member's state: %v", err)
	}
	if err := joiner.fsm.Restore(io.NopCloser(bytes.NewReader(raw))); err != nil {
		t.Fatalf("restore the removed member's state: %v", err)
	}
	if !joiner.Receptive() {
		t.Error("the joiner follows a state that does not commit its own row under its own key")
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), leader.State().TrustLedger()); err != nil {
		t.Errorf("the genuine leader's push was refused: %v", err)
	}
	if joiner.KnownKey(removedKey) {
		t.Error("after the genuine push the TLS layer still knows the removed member's key")
	}
	if _, known := joiner.KeyOf("n2"); known {
		t.Error("after the genuine push the joiner still believes a key for the removed member")
	}
}

// TestSec3CapturedJoinerRefusesTheGenuineLeaderWithoutConflict: [S2-1, the runtime half: a joiner
// started with --cluster-identity must never apply a genesis record another anchor signed, whoever
// replicates it. The state machine refuses it and stops the node (a divergence that names both
// identities), so the joiner never runs the other cluster and is still receptive when the genuine
// leader pushes]. Key checks are off only so a plain-TCP test Raft can play the other leader. Red
// while only checkIdentityAtOpen compares the applied genesis with --cluster-identity.
func TestSec3CapturedJoinerRefusesTheGenuineLeaderWithoutConflict(t *testing.T) {
	genuine := clusterOf(t, "n1")
	identity := genuine.State().AnchorKeyID()

	other := clusterOf(t, "n2") // another cluster entirely, its own anchor
	otherIdentity := other.State().AnchorKeyID()
	cfg := quickRaft(t, t.TempDir(), "n3")
	cfg.Bootstrap, cfg.ClusterIdentity = false, identity
	joiner := openOrFail(t, cfg)
	if _, err := other.Join(JoinRequest{
		Member:     Member{ID: "n3", PublicKey: trustPublic("n3"), Incarnation: 1, DataAddr: cfg.Listener.Addr().String()},
		RaftAddr:   cfg.Listener.Addr().String(),
		PlacingSet: make([]byte, 1024),
	}); err != nil {
		t.Fatalf("setup: the other cluster's join: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !joiner.IsDiverged() && joiner.State().AnchorKeyID() == "" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := joiner.State().AnchorKeyID(); got == otherIdentity {
		t.Fatalf("the joiner started with --cluster-identity %s applied cluster %s", identity, got)
	}
	record, diverged := joiner.Divergence()
	if !diverged || !strings.Contains(record.Reason, identity) || !strings.Contains(record.Reason, otherIdentity) {
		t.Errorf("the other cluster's genesis: divergence %v %q, want one that names both identities", diverged, record.Reason)
	}
	if !joiner.Receptive() {
		t.Error("the joiner stopped being receptive after refusing another cluster's state")
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), genuine.State().TrustLedger()); err != nil {
		t.Errorf("the genuine leader's push was refused: %v", err)
	}
}

// TestSec3VoteSignNeedsNoLeadership: [S3-2: a voter signs the entry that records a node's own vote
// only for the leader it follows, since only a leader records its own vote (recordOwnVote). A node
// the signer's uncommitted Raft configuration counts as a voter, and that is not the leader, gets
// nothing]. Red while SignVoteFor never asks who leads.
func TestSec3VoteSignNeedsNoLeadership(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	_, scfg := joinSecond(t, leader)
	// Promote through the library only, leaving SET_VOTERS uncommitted: the window.
	if err := leader.raft.AddVoter("n2", hraft.ServerAddress(scfg.Listener.Addr().String()), 0, 0).Error(); err != nil {
		t.Fatalf("setup: AddVoter: %v", err)
	}
	if voter, err := leader.ConfiguredVoter("n2"); err != nil || !voter {
		t.Fatalf("setup: n2 is not a voter of n1's configuration (%v, %v)", voter, err)
	}
	sig, err := leader.SignVoteFor("n2", len(leader.State().Ledger))
	if err == nil {
		t.Fatalf("n1 signed a vote for n2, which does not lead (leader %q, signer %s)", leader.Leader(), sig.Signer)
	}
	if !strings.Contains(err.Error(), "lead") {
		t.Errorf("the refusal %q does not say the asker must lead", err)
	}
}

// TestSec3OwnVoteAsksTheNextVoterAfterABadSignature: [S4-3: a leader recording its own vote checks
// the signature a voter returned before proposing it, and asks the next voter when it does not
// verify, so one voter answering garbage cannot keep the leader's vote unrecorded]. Red while
// recordOwnVote proposes the first signature it gets and leaves the loop on the refusal.
func TestSec3OwnVoteAsksTheNextVoterAfterABadSignature(t *testing.T) {
	leader := clusterOf(t, "n1")
	for _, id := range []string{"n2", "n4"} {
		commitMember(t, leader, id, MemberActive)
		if _, err := proposeCompleted(leader, CommandSetVoters, SetVotersBody(id, true, nil)); err != nil {
			t.Fatalf("setup: vote %s: %v", id, err)
		}
	}
	if _, err := proposeCompleted(leader, CommandSetVoters, SetVotersBody("n1", false, nil)); err != nil {
		t.Fatalf("setup: unvote n1: %v", err)
	}
	st := leader.State()
	leader.cfg.AskVoteSignature = func(_ context.Context, voter string, position int) (LedgerSignature, error) {
		if voter == "n2" {
			return LedgerSignature{Signer: voter, Sig: make([]byte, 64)}, nil
		}
		if voter == "n4" {
			return SignLedgerEntry(trustKey("n4"), "n4", st.ClusterID, position, LedgerEntry{Kind: LedgerVoter, ID: "n1", Voting: true}), nil
		}
		return LedgerSignature{}, errors.New("not a voter")
	}
	recorded, err := leader.recordOwnVote(st)
	if err != nil || !recorded {
		t.Fatalf("recordOwnVote with a bad signature from n2 and a good one from n4: recorded %v, %v", recorded, err)
	}
	for _, e := range leader.State().Ledger[len(st.Ledger):] {
		if e.Kind == LedgerVoter && e.ID == "n1" && (len(e.Signatures) != 1 || e.Signatures[0].Signer != "n4") {
			t.Errorf("n1's vote carries %+v, want n4's signature alone", e.Signatures)
		}
	}
}
