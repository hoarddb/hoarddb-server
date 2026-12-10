package cluster

import (
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/transport"
)

// pinnedRaft opens a bootstrapped n1 that binds keys to members (VerifyKeys), so AdmitPeer
// runs its membership rules and not the development mode's handshake rules alone.
func pinnedRaft(t *testing.T) *Raft {
	t.Helper()
	cfg := quickRaft(t, t.TempDir(), "n1")
	cfg.VerifyKeys = true
	return openOrFail(t, cfg)
}

// pinnedHello is the handshake of member id on channel, with the key the cluster commits for it.
func pinnedHello(r *Raft, channel byte, id string) transport.Handshake {
	hello := admissionHello(channel, id)
	hello.ClusterID = r.State().ClusterID
	hello.PeerFingerprint = KeyID(trustPublic(id))
	return hello
}

// commitMember registers id at incarnation 1 and moves its row to state.
func commitMember(t *testing.T, r *Raft, id string, state MemberState) {
	t.Helper()
	propose := func(kind byte, body []byte) {
		t.Helper()
		if _, err := r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(r.State().StateSeq), Body: trustSigned(r.State(), kind, body)}); err != nil {
			t.Fatalf("committing %v for %s: %v", kind, id, err)
		}
	}
	propose(CommandRegisterMember, fsmRegisterBody(id, 1, id+":1", false))
	propose(CommandSetMemberState, fsmSetMemberStateBody(id, state.String()))
}

var admissionChannels = []byte{transport.HandshakeChannelRaft, transport.HandshakeChannelData, transport.HandshakeChannelControl, transport.HandshakeChannelSeed}

// TestADeadMemberIsRefusedWhereItServesAndStillVotes: [admission spec S1, the one new mechanism: a
// member whose committed row is dead, presenting the incarnation the row holds (so the incarnation
// check passes it), is refused on the data, control and seed channels, and the refusal names the
// node, its state and the replace-node statement at its committed address. A member that is down
// is still admitted: it returns by itself]. Red while AdmitPeer looks up the row and never reads
// its state.
//
// The Raft channel admits the dead member, and must: its row is dead but it is still a voter until
// a removal takes it out of the configuration, and the leader counts its acknowledgements. Refused
// there, it could acknowledge an entry yet never be elected, and a cluster whose leader then stops
// has no member that can win (review finding F1; the cluster-level proof is the harness test
// TestADeadVoterThatRunsStillLetsTheClusterElect). Red while the dead refusal ignores the channel.
func TestADeadMemberIsRefusedWhereItServesAndStillVotes(t *testing.T) {
	r := pinnedRaft(t)
	commitMember(t, r, "n2", MemberDown)
	for _, channel := range admissionChannels {
		if err := r.AdmitPeer(pinnedHello(r, channel, "n2"), channel != transport.HandshakeChannelRaft); err != nil {
			t.Fatalf("a down member was refused on the %s channel, and a down member returns by itself: %v", transport.Channel(channel), err)
		}
	}
	if _, err := r.Propose(Command{Version: CommandVersion, Kind: CommandSetMemberState, BaseSeq: uint64(r.State().StateSeq), Body: fsmSetMemberStateBody("n2", "dead")}); err != nil {
		t.Fatal(err)
	}
	for _, channel := range admissionChannels {
		err := r.AdmitPeer(pinnedHello(r, channel, "n2"), channel != transport.HandshakeChannelRaft)
		if channel == transport.HandshakeChannelRaft {
			if err != nil {
				t.Errorf("the raft channel refused n2, whose row is dead but which is still a voter, so it can acknowledge entries and never be elected: %v", err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("the %s channel admitted n2, whose committed row is dead, at its unchanged incarnation", transport.Channel(channel))
		}
		for _, want := range []string{"refused n2: it is dead and must be re-admitted", "'replace-node n2 --with n2@n2:1'", "empty ring directory"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the %s refusal lacks %q: %v", transport.Channel(channel), want, err)
			}
		}
	}
}

// TestTheDeadRefusalJudgesOnlyARowTheLookupFound: [GUARD admission build doc trap 3: the state is
// read only from the row the member lookup found. A node that is not a member, whose id sorts onto
// a dead member's position in the table, is told to join, not to replace the dead member; and a
// joiner that has applied no cluster state still takes its leader on the Raft channel, which is how
// its admission completes]. Guard-only: green before the dead refusal existed. BREAK: read the
// state at the lookup's index before checking that the lookup found the id.
func TestTheDeadRefusalJudgesOnlyARowTheLookupFound(t *testing.T) {
	r := pinnedRaft(t)
	commitMember(t, r, "n2", MemberDead)
	// "n1x" sorts between n1 and n2, so a failed lookup returns the index of n2's dead row.
	err := r.AdmitPeer(pinnedHello(r, transport.HandshakeChannelControl, "n1x"), true)
	if err == nil {
		t.Fatal("a node that is not a member was admitted")
	}
	if !strings.Contains(err.Error(), "refused n1x: it is not a member of this cluster") || !strings.Contains(err.Error(), "'join n1x@<host:port>'") || strings.Contains(err.Error(), "dead") {
		t.Fatalf("a node that is not a member was judged by the dead row beside its id: %v", err)
	}

	cfg := quickRaft(t, t.TempDir(), "n3")
	cfg.Bootstrap = false
	cfg.VerifyKeys = true
	joiner := openOrFail(t, cfg)
	if err := joiner.AdmitPeer(pinnedHello(r, transport.HandshakeChannelRaft, "n1"), false); err == nil {
		t.Fatal("a joiner that has applied no cluster state and was pushed no ledger admitted a key it cannot know")
	}
	if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), r.State().TrustLedger()); err != nil {
		t.Fatalf("the joiner refused its leader's ledger: %v", err)
	}
	if err := joiner.AdmitPeer(pinnedHello(r, transport.HandshakeChannelRaft, "n1"), false); err != nil {
		t.Fatalf("a joiner that has applied no cluster state refused, on the Raft channel, the leader its pushed ledger names: %v", err)
	}
}

// TestTheDeadRefusalIsLoggedOnceAMinutePerMember: [admission review finding F5: a dead member that
// still runs redials the data and control channels for as long as it is up, and each dial is
// refused. The refusing node's log is where its operator reads the replace-node statement, so the
// refusal is a WARN there, once a minute per member and not once per connection; the dials between
// are DEBUG]. Red while the channel servers close a refused connection and log nothing.
func TestTheDeadRefusalIsLoggedOnceAMinutePerMember(t *testing.T) {
	logs := &lockedLog{}
	cfg := quickRaft(t, t.TempDir(), "n1")
	cfg.VerifyKeys = true
	cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: logs})
	r := openOrFail(t, cfg)
	commitMember(t, r, "n2", MemberDead)
	clock := time.Unix(1_700_000_000, 0)
	r.now = func() time.Time { return clock }
	const line = "refused n2: it is dead and must be re-admitted"
	for range 5 {
		for _, channel := range []byte{transport.HandshakeChannelData, transport.HandshakeChannelControl} {
			if err := r.AdmitPeer(pinnedHello(r, channel, "n2"), true); err == nil {
				t.Fatalf("the %s channel admitted n2, whose row is dead", transport.Channel(channel))
			}
		}
		clock = clock.Add(10 * time.Second)
	}
	if got := strings.Count(logs.String(), line); got != 1 {
		t.Fatalf("%d WARN lines for ten refused dials in 50 seconds, want 1:\n%s", got, logs.String())
	}
	if !strings.Contains(logs.String(), "'replace-node n2 --with n2@n2:1'") {
		t.Fatalf("the WARN line does not carry the statement that brings n2 back:\n%s", logs.String())
	}
	clock = clock.Add(time.Minute)
	if err := r.AdmitPeer(pinnedHello(r, transport.HandshakeChannelData, "n2"), true); err == nil {
		t.Fatal("the data channel admitted n2, whose row is dead")
	}
	if got := strings.Count(logs.String(), line); got != 2 {
		t.Fatalf("%d WARN lines after the minute, want 2:\n%s", got, logs.String())
	}
}

// TestAPeerIsVerifiedFromCommittedStateNotConfig: [admission spec S2a: the handshake's key source
// is the committed row. A key added by a commit is accepted with nothing reopened; the node's
// configuration is not believed once it holds state, neither for a member (whose configured key
// differs) nor for a node no row names; and when the row goes, or returns under another key, the
// next connection under the old key is refused]. Red while AdmitPeer reads the configured keys.
func TestAPeerIsVerifiedFromCommittedStateNotConfig(t *testing.T) {
	cfg := quickRaft(t, t.TempDir(), "n1")
	cfg.VerifyKeys = true
	r := openOrFail(t, cfg)
	admit := func(id string, key []byte, channel byte) error {
		hello := admissionHello(channel, id)
		hello.ClusterID = r.State().ClusterID
		hello.PeerFingerprint = KeyID(key)
		return r.AdmitPeer(hello, channel != transport.HandshakeChannelRaft)
	}
	refused := func(what, id string, key []byte) {
		t.Helper()
		for _, channel := range []byte{transport.HandshakeChannelData, transport.HandshakeChannelControl, transport.HandshakeChannelRaft} {
			if err := admit(id, key, channel); err == nil {
				t.Fatalf("%s was admitted on channel %d", what, channel)
			}
		}
	}
	served := func(what, id string, key []byte) {
		t.Helper()
		for _, channel := range []byte{transport.HandshakeChannelData, transport.HandshakeChannelControl, transport.HandshakeChannelRaft} {
			if err := admit(id, key, channel); err != nil {
				t.Fatalf("%s was refused on channel %d: %v", what, channel, err)
			}
		}
	}

	refused("n2 before any row names it", "n2", trustPublic("n2"))
	commitMember(t, r, "n2", MemberActive)
	served("n2 under the key its row committed, with nothing reopened", "n2", trustPublic("n2"))
	refused("n2 under the key the configuration names", "n2", trustPublic("configured n2"))
	refused("n2 under another member's committed key", "n2", trustPublic("n1"))
	refused("a node only the configuration names", "n9", trustPublic("configured n9"))
	if got, known := r.KeyOf("n2"); !known || got != KeyID(trustPublic("n2")) {
		t.Fatalf("KeyOf(n2) = %q, %v; want the committed key", got, known)
	}
	if !r.KnownKey(KeyID(trustPublic("n2"))) || r.KnownKey(KeyID(trustPublic("configured n2"))) || r.KnownKey("") {
		t.Fatal("KnownKey does not follow the committed rows")
	}

	// The identity returns on another machine: the row moves to a new key under a higher incarnation.
	propose := func(kind byte, body []byte) {
		t.Helper()
		if _, err := r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(r.State().StateSeq), Body: body}); err != nil {
			t.Fatalf("committing kind 0x%02x: %v", kind, err)
		}
	}
	propose(CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	returning := TrustRow{ID: "n2", PublicKey: trustPublic("n2 on a new machine"), Incarnation: 2, DataAddr: "n2:1"}
	propose(CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "joining"), fsmI64("incarnation", 2), fsmBin("public_key", returning.PublicKey),
		LedgerSigsElement(r.SignEntry(r.State(), LedgerEntry{Kind: LedgerAdmit, Row: returning}))))
	propose(CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	hello := admissionHello(transport.HandshakeChannelData, "n2")
	hello.ClusterID, hello.Incarnation, hello.PeerFingerprint = r.State().ClusterID, 2, KeyID(trustPublic("n2"))
	if err := r.AdmitPeer(hello, true); err == nil {
		t.Fatal("n2's old key was admitted after the row committed another")
	}
	hello.PeerFingerprint = KeyID(returning.PublicKey)
	if err := r.AdmitPeer(hello, true); err != nil {
		t.Fatalf("n2's new key was refused after the row committed it: %v", err)
	}

	// The row is marked removed: the next connection is refused, under either key. The key stays
	// in the committed row (a removal writes no ledger entry); the refusal is the row's state.
	if _, err := proposeRemoval(r, "n2"); err != nil {
		t.Fatal(err)
	}
	if err := r.AdmitPeer(hello, true); err == nil {
		t.Fatal("n2 was admitted after its row was removed")
	}
}

// TestARemovedMemberIsRefusedOnEveryChannelTheRaftChannelIncluded: [a member whose committed row
// is removed is refused on the Raft channel too, unlike a dead one, which still votes: it holds no
// vote and no election can need it, and the refusal says it was removed and how it returns. The
// row's key stays in the committed row, so the refusal is the row's state and not an unknown key].
// BREAK: let a removed row through the Raft channel as a dead one is.
func TestARemovedMemberIsRefusedOnEveryChannelTheRaftChannelIncluded(t *testing.T) {
	r := pinnedRaft(t)
	commitMember(t, r, "n2", MemberDown)
	if _, err := proposeRemoval(r, "n2"); err != nil {
		t.Fatal(err)
	}
	for _, channel := range admissionChannels {
		err := r.AdmitPeer(pinnedHello(r, channel, "n2"), channel != transport.HandshakeChannelRaft)
		if err == nil {
			t.Fatalf("the %s channel admitted n2, whose committed row is removed", transport.Channel(channel))
		}
		for _, want := range []string{"refused n2: it was removed from this cluster", "empty ring directory"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the %s refusal lacks %q: %v", transport.Channel(channel), want, err)
			}
		}
	}
}
