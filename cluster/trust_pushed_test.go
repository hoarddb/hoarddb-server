package cluster

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// joinerAt opens a node at dir that waits to be joined: no bootstrap, keys verified, nothing
// configured but identity.
func joinerAt(t *testing.T, dir, id, identity string) *Raft {
	t.Helper()
	cfg := quickRaft(t, dir, id)
	cfg.Bootstrap, cfg.VerifyKeys, cfg.ClusterIdentity = false, true, identity
	return openOrFail(t, cfg)
}

// clusterOf bootstraps a one-node cluster led by id; each one mints its own anchor.
func clusterOf(t *testing.T, id string) *Raft {
	t.Helper()
	return openOrFail(t, quickRaft(t, t.TempDir(), id))
}

func helloAs(id string, channel byte) transport.Handshake {
	hello := admissionHello(channel, id)
	hello.PeerFingerprint = KeyID(trustPublic(id))
	return hello
}

// TestAJoinerVerifiesAMemberFromTheLedgerAlone: [admission spec S2a, 4.5: a joiner started with no
// key of any member is pushed the ledger by the leader that joins it, and from that alone believes a
// member that is not the founder, under the key the ledger commits for it, and nobody else].
// Red while a joiner believes only the keys it was started with.
func TestAJoinerVerifiesAMemberFromTheLedgerAlone(t *testing.T) {
	leader := clusterOf(t, "n1")
	commitMember(t, leader, "n2", MemberActive)
	joiner := joinerAt(t, t.TempDir(), "n3", leader.State().AnchorKeyID())
	if _, known := joiner.KeyOf("n2"); known {
		t.Fatal("the joiner holds a key for n2 before any ledger: the test would prove nothing")
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), leader.State().TrustLedger()); err != nil {
		t.Fatalf("the joiner refused the ledger its leader pushed: %v", err)
	}
	if got, known := joiner.KeyOf("n2"); !known || got != KeyID(trustPublic("n2")) {
		t.Fatalf("KeyOf(n2) = %q, %v after the ledger: want n2's committed key", got, known)
	}
	if err := joiner.AdmitPeer(helloAs("n2", transport.HandshakeChannelRaft), false); err != nil {
		t.Fatalf("the joiner refused n2, a member its ledger commits: %v", err)
	}
	if !joiner.KnownKey(KeyID(trustPublic("n2"))) || joiner.KnownKey(KeyID(trustPublic("n9"))) {
		t.Fatal("the joiner's TLS layer does not follow the ledger's keys")
	}
}

// TestAJoinerRefusesTheSameIdWithADifferentKey: [admission spec S2a: the ledger's public_key and the
// key the asker's connection authenticated with disagree: the ledger is refused and nothing is
// believed or bound].
func TestAJoinerRefusesTheSameIdWithADifferentKey(t *testing.T) {
	leader := clusterOf(t, "n1")
	dir := t.TempDir()
	joiner := joinerAt(t, dir, "n3", "")
	err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("an impostor of n1")), leader.State().TrustLedger())
	if err == nil || !strings.Contains(err.Error(), "the ledger it sent holds key "+KeyID(trustPublic("n1"))+" for n1") {
		t.Fatalf("a ledger pushed under another key than the one it commits for its sender: %v", err)
	}
	if _, known := joiner.KeyOf("n1"); known {
		t.Fatal("the refused ledger's keys are believed")
	}
	if _, err := os.Stat(filepath.Join(dir, IdentityFileName)); !os.IsNotExist(err) {
		t.Fatalf("a refused ledger bound the joiner: %v", err)
	}
}

// TestAJoinerWithoutAnIdentityBindsToTheFirstClusterAndRefusesASecond: [owner ruling 2026-11-23:
// without --cluster-identity a joiner accepts the first cluster that admits it, records that
// identity, and refuses any other with a text that names the identity and how to reset].
func TestAJoinerWithoutAnIdentityBindsToTheFirstClusterAndRefusesASecond(t *testing.T) {
	first, second := clusterOf(t, "n1"), clusterOf(t, "m1")
	dir := t.TempDir()
	joiner := joinerAt(t, dir, "n3", "")
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), first.State().TrustLedger()); err != nil {
		t.Fatalf("a joiner with no identity refused the first cluster: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, IdentityFileName))
	if err != nil || !strings.Contains(string(raw), first.State().AnchorKeyID()) {
		t.Fatalf("the binding to the first cluster was not recorded (%v): %q", err, raw)
	}
	err = joiner.AcceptPushedLedger("m1", KeyID(trustPublic("m1")), second.State().TrustLedger())
	if err == nil || !strings.Contains(err.Error(), "bound to cluster "+first.State().AnchorKeyID()) || !strings.Contains(err.Error(), "move its data directory aside") {
		t.Fatalf("a bound joiner and a second cluster: %v", err)
	}
}

// TestAJoinerWithAnIdentityRefusesAWrongClusterAndAcceptsTheRightOne: [owner ruling 2026-11-23: with
// --cluster-identity the joiner refuses any other cluster's ledger from the start].
func TestAJoinerWithAnIdentityRefusesAWrongClusterAndAcceptsTheRightOne(t *testing.T) {
	right, wrong := clusterOf(t, "n1"), clusterOf(t, "m1")
	joiner := joinerAt(t, t.TempDir(), "n3", right.State().AnchorKeyID())
	err := joiner.AcceptPushedLedger("m1", KeyID(trustPublic("m1")), wrong.State().TrustLedger())
	if err == nil || !strings.Contains(err.Error(), "--cluster-identity") {
		t.Fatalf("a joiner started with another cluster's identity took this one's ledger: %v", err)
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), right.State().TrustLedger()); err != nil {
		t.Fatalf("a joiner refused the cluster it was started with: %v", err)
	}
}

// TestAJoinersClusterBindingSurvivesARestart: [owner ruling 2026-11-23: the binding is durable: a
// joiner stopped after it bound itself, and started again with no identity and no log, still
// refuses another cluster and still takes its own].
func TestAJoinersClusterBindingSurvivesARestart(t *testing.T) {
	first, second := clusterOf(t, "n1"), clusterOf(t, "m1")
	dir := t.TempDir()
	joiner := joinerAt(t, dir, "n3", "")
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), first.State().TrustLedger()); err != nil {
		t.Fatal(err)
	}
	if err := joiner.Close(); err != nil {
		t.Fatal(err)
	}
	again := joinerAt(t, dir, "n3", "")
	if err := again.AcceptPushedLedger("m1", KeyID(trustPublic("m1")), second.State().TrustLedger()); err == nil {
		t.Fatal("a restarted joiner forgot the cluster it bound itself to")
	}
	if err := again.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), first.State().TrustLedger()); err != nil {
		t.Fatalf("a restarted joiner refused the cluster it is bound to: %v", err)
	}
}

// TestAStartWithAnotherIdentityThanTheBindingIsRefused: a node bound to one cluster, started with
// --cluster-identity naming another, does not open, and says which identity binds it.
func TestAStartWithAnotherIdentityThanTheBindingIsRefused(t *testing.T) {
	first, second := clusterOf(t, "n1"), clusterOf(t, "m1")
	dir := t.TempDir()
	joiner := joinerAt(t, dir, "n3", "")
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), first.State().TrustLedger()); err != nil {
		t.Fatal(err)
	}
	if err := joiner.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := quickRaft(t, dir, "n3")
	cfg.Bootstrap, cfg.VerifyKeys, cfg.ClusterIdentity = false, true, second.State().AnchorKeyID()
	_, err := OpenRaft(cfg)
	_ = cfg.Listener.Close()
	if err == nil || !strings.Contains(err.Error(), "binds it to cluster "+first.State().AnchorKeyID()) {
		t.Fatalf("a bound node opened under another --cluster-identity: %v", err)
	}
}
