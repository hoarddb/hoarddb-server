package cluster

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The tests in this file are the independent security verifier's proofs of concept of 2026-11-24,
// kept under their names and made to fail on the holes they found (S2-a, S2-b, S3-c, S3-d).

// TestVerifierPoCTruncatedPushAfterTheLeadersRestoresARevokedKey: [S2-a: a joiner that accepted its
// leader's current ledger must not take a later, shorter push of the same cluster's genuine prefix
// from a removed member: a pushed ledger extends the one accepted before it, or it is refused].
func TestVerifierPoCTruncatedPushAfterTheLeadersRestoresARevokedKey(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive)
	withN2 := leader.State().TrustLedger()
	if _, err := proposeRemoval(leader, "n2"); err != nil {
		t.Fatalf("remove n2: %v", err)
	}
	current := leader.State().TrustLedger()
	joiner := joinerAt(t, t.TempDir(), "n3", leader.State().AnchorKeyID())
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), current); err != nil {
		t.Fatalf("the leader's current ledger: %v", err)
	}
	if err := joiner.AcceptPushedLedger("n2", KeyID(trustPublic("n2")), withN2); err == nil {
		t.Error("a removed member's shorter push was accepted after the leader's longer one")
	}
	if _, known := joiner.KeyOf("n2"); known {
		t.Error("the removed member's key is believed again")
	}
	if err := joiner.AdmitPeer(helloAs("n2", transport.HandshakeChannelRaft), false); err == nil {
		t.Error("the removed member is admitted on the Raft channel")
	}
}

// TestVerifierPoCRestartedMemberCureUndoneByRevokedPush: [S2-a: a restarted member that was down
// across a removal takes the leader's push (the cure) and must refuse the removed member's later
// push of its own older ledger].
func TestVerifierPoCRestartedMemberCureUndoneByRevokedPush(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	follower, fcfg := joinSecond(t, leader)
	addr := fcfg.Listener.Addr().String()
	commitMember(t, leader, "n4", MemberActive)
	awaitApplied(t, follower, leader.State().StateSeq)
	old := leader.State().TrustLedger()
	dir := follower.cfg.Dir
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := proposeRemoval(leader, "n4"); err != nil {
		t.Fatalf("remove n4: %v", err)
	}
	current := leader.State().TrustLedger()
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := restartOnAddr(t, dir, "n2", addr)
	if err := restarted.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), current); err != nil {
		t.Fatalf("leader push: %v", err)
	}
	if _, known := restarted.KeyOf("n4"); known {
		t.Fatal("setup: n4 believed after the leader's push")
	}
	if err := restarted.AcceptPushedLedger("n4", KeyID(trustPublic("n4")), old); err == nil {
		t.Error("the removed member's older ledger was accepted after the leader's")
	}
	if _, known := restarted.KeyOf("n4"); known {
		t.Error("the removed member's push undid the leader's cure")
	}
}

// TestVerifierPoCNonVoterForgesLeaderKey: [S2-b, owner ruling 2026-11-24: a pushed ledger refuses
// a self-signed vote; a vote entry arriving in a pushed ledger must be signed by a voter the entries
// before it establish. Otherwise any member could vote itself in and re-key the leader on a joiner].
func TestVerifierPoCNonVoterForgesLeaderKey(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive)
	st := leader.State()
	l := st.TrustLedger()
	if slices.Contains(st.Voters, "n2") {
		t.Fatal("setup: n2 is a voter")
	}
	vote := LedgerEntry{Kind: LedgerVoter, ID: "n2", Voting: true}
	vote.Signatures = []LedgerSignature{SignLedgerEntry(trustKey("n2"), "n2", st.ClusterID, len(l.Entries), vote)}
	l.Entries = append(append([]LedgerEntry(nil), l.Entries...), vote)
	at, _ := st.memberIndex("n1")
	row := st.Members[at].TrustRow()
	row.Incarnation++
	row.PublicKey = trustPublic("attacker")
	admit := LedgerEntry{Kind: LedgerAdmit, Row: row}
	admit.Signatures = []LedgerSignature{SignLedgerEntry(trustKey("n2"), "n2", st.ClusterID, len(l.Entries), admit)}
	l.Entries = append(l.Entries, admit)
	joiner := joinerAt(t, t.TempDir(), "n3", st.AnchorKeyID())
	if err := joiner.AcceptPushedLedger("n2", KeyID(trustPublic("n2")), l); err == nil {
		t.Error("a ledger with a self-signed vote was accepted from a push")
	}
	if got, _ := joiner.KeyOf("n1"); got == KeyID(trustPublic("attacker")) {
		t.Error("a non-voter's forged ledger re-keyed the leader on a joiner started with the right identity")
	}
}

// TestVerifierPoCAStrangersSelfMintedLedgerBindsAFreshNode: [S3-c, the design as ruled, pinned: a
// fresh node started with no --cluster-identity is bound by the first self-consistent ledger that
// reaches its internode port, a stranger's included. That is why the documentation says to pass
// --cluster-identity on any network you do not control; this test fails if that changes silently].
func TestVerifierPoCAStrangersSelfMintedLedgerBindsAFreshNode(t *testing.T) {
	stranger := clusterOf(t, "evil")
	dir := t.TempDir()
	joiner := joinerAt(t, dir, "n3", "")
	if err := joiner.AcceptPushedLedger("evil", KeyID(trustPublic("evil")), stranger.State().TrustLedger()); err != nil {
		t.Fatalf("a fresh node with no identity refused a self-consistent ledger: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, IdentityFileName))
	if err != nil || !strings.Contains(string(raw), stranger.State().AnchorKeyID()) {
		t.Fatalf("the fresh node was not bound to the first cluster (%v): %q", err, raw)
	}
	if err := joiner.AdmitPeer(helloAs("evil", transport.HandshakeChannelRaft), false); err != nil {
		t.Fatalf("the node bound to the stranger's cluster refused its leader on Raft: %v", err)
	}
	withIdentity := joinerAt(t, t.TempDir(), "n4", "SHA256:"+strings.Repeat("0", 64))
	if err := withIdentity.AcceptPushedLedger("evil", KeyID(trustPublic("evil")), stranger.State().TrustLedger()); err == nil {
		t.Fatal("a node started with --cluster-identity took a stranger's cluster")
	}
}

// TestAPushedLedgerMustContinueTheRestartedMembersOwnLedger: [S3-d: a restarted member refuses a
// push whose entries are not its own log's ledger with more after it: a ledger cut short, or one
// whose first entries differ]. Red with extendsDiskLedger made to accept everything.
func TestAPushedLedgerMustContinueTheRestartedMembersOwnLedger(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	follower, fcfg := joinSecond(t, leader)
	addr := fcfg.Listener.Addr().String()
	short := leader.State().TrustLedger()
	commitMember(t, leader, "n4", MemberActive)
	awaitApplied(t, follower, leader.State().StateSeq)
	dir := follower.cfg.Dir
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := restartOnAddr(t, dir, "n2", addr)
	if err := restarted.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), short); err == nil {
		t.Error("a restarted member took a ledger shorter than its own log's")
	}
	if _, known := restarted.KeyOf("n4"); !known {
		t.Error("the refused short ledger replaced the member's own keys")
	}
}
