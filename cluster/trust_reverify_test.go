package cluster

import (
	"strings"
	"testing"
)

// The re-verification proofs of concept of 2026-11-24, kept under their names.

// TestReverifyRemovedVoterForkLocksOutTheLeader: [owner ruling 2026-11-24, fail closed on conflict:
// a removed voter forks the ledger from the prefix in which it still votes, re-keys n1 and pushes
// first; the leader's genuine ledger then conflicts with it (neither continues the other). The node
// must then believe neither pushed table: on a fresh joiner it trusts no key at all, n1's real key
// and the attacker's alike, until it is restarted and joined again].
func TestReverifyRemovedVoterForkLocksOutTheLeader(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive)
	if _, err := proposeCompleted(leader, CommandSetVoters, SetVotersBody("n2", true, nil)); err != nil {
		t.Fatalf("vote n2: %v", err)
	}
	st := leader.State()
	prefix := st.TrustLedger()
	if _, err := proposeCompleted(leader, CommandSetVoters, SetVotersBody("n2", false, nil)); err != nil {
		t.Fatalf("unvote n2: %v", err)
	}
	if _, err := proposeRemoval(leader, "n2"); err != nil {
		t.Fatalf("remove n2: %v", err)
	}
	current := leader.State().TrustLedger()
	at, _ := st.memberIndex("n1")
	row := st.Members[at].TrustRow()
	row.Incarnation++
	row.PublicKey = trustPublic("attacker")
	forged := LedgerEntry{Kind: LedgerAdmit, Row: row}
	forged.Signatures = []LedgerSignature{SignLedgerEntry(trustKey("n2"), "n2", st.ClusterID, len(prefix.Entries), forged)}
	fork := prefix
	fork.Entries = append(append([]LedgerEntry(nil), prefix.Entries...), forged)

	joiner := joinerAt(t, t.TempDir(), "n3", st.AnchorKeyID())
	if err := joiner.AcceptPushedLedger("n2", KeyID(trustPublic("n2")), fork); err != nil {
		t.Fatalf("setup: the fork, pushed first, was refused: %v", err)
	}
	err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), current)
	if err == nil || !strings.Contains(err.Error(), "conflict") || !strings.Contains(err.Error(), "--cluster-identity") {
		t.Errorf("the conflicting genuine push: %v, want a refusal that names the conflict and the fix", err)
	}
	if got, known := joiner.KeyOf("n1"); known {
		t.Errorf("after two conflicting pushes the joiner still believes a key for n1 (%s); it must believe neither", got)
	}
	if joiner.KnownKey(KeyID(trustPublic("attacker"))) || joiner.KnownKey(KeyID(trustPublic("n1"))) {
		t.Error("the TLS layer still knows a key from one of the conflicting pushes")
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), current); err == nil {
		t.Error("a push after the conflict was accepted; the node must be restarted and joined again")
	}
}

// TestReverifyCommittedSelfSignedVoteBlocksEveryPush: [owner ruling 2026-11-24, never commit a
// self-signed vote: the state machine refuses a vote signed only by the member it makes a voter,
// so no committed ledger holds one and every ledger stays pushable].
func TestReverifyCommittedSelfSignedVoteBlocksEveryPush(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive)
	st := leader.State()
	vote := LedgerEntry{Kind: LedgerVoter, ID: "n2", Voting: true}
	sigs := []LedgerSignature{SignLedgerEntry(trustKey("n2"), "n2", st.ClusterID, len(st.Ledger), vote)}
	if _, err := proposeCompleted(leader, CommandSetVoters, SetVotersBody("n2", true, sigs)); err == nil {
		t.Error("the state machine committed a self-signed vote")
	}
	joiner := joinerAt(t, t.TempDir(), "n3", st.AnchorKeyID())
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), leader.State().TrustLedger()); err != nil {
		t.Errorf("an honest leader's ledger was refused by a joiner: %v", err)
	}
}
