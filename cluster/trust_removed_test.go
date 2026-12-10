package cluster

import (
	"net"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestARemovedMemberIsRefusedOnEveryChannelInEveryTrustWindow: [a removal revokes the key in the
// ledger, so the three places a node believes a key before the cluster has reached it refuse the
// removed member on every channel: the ledger a leader pushed after the removed member's own
// shorter push, the removed member's later push of its complete older ledger, and the keys of the
// node's own disk when its log holds the removal past its snapshot]. BREAK: write no ledger entry
// for a removal.
func TestARemovedMemberIsRefusedOnEveryChannelInEveryTrustWindow(t *testing.T) {
	channels := []byte{transport.HandshakeChannelRaft, transport.HandshakeChannelData, transport.HandshakeChannelControl, transport.HandshakeChannelSeed}
	refused := func(t *testing.T, r *Raft, id, window string) {
		t.Helper()
		for _, channel := range channels {
			if err := r.AdmitPeer(helloAs(id, channel), channel != transport.HandshakeChannelRaft); err == nil {
				t.Errorf("%s: %s was admitted on the %s channel after its removal", window, id, transport.Channel(channel))
			}
		}
	}

	t.Run("a pushed ledger", func(t *testing.T) {
		leader := clusterOf(t, "n1")
		commitMember(t, leader, "n2", MemberActive)
		older := leader.State()
		if _, err := proposeRemoval(leader, "n2"); err != nil {
			t.Fatalf("remove n2: %v", err)
		}
		joiner := joinerAt(t, t.TempDir(), "n3", older.AnchorKeyID())
		if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), leader.State().TrustLedger()); err != nil {
			t.Fatalf("the leader's push was refused: %v", err)
		}
		refused(t, joiner, "n2", "after the leader's push")
		// The removed member pushes the longest ledger it holds, which ends before its removal.
		if err := joiner.AcceptPushedLedger("n2", KeyID(trustPublic("n2")), older.TrustLedger()); err == nil {
			t.Error("the removed member's older ledger was accepted after the leader's")
		}
		refused(t, joiner, "n2", "after the removed member's own push")
	})

	t.Run("the removed member pushes first", func(t *testing.T) {
		leader := clusterOf(t, "n1")
		commitMember(t, leader, "n2", MemberActive)
		older := leader.State()
		if _, err := proposeRemoval(leader, "n2"); err != nil {
			t.Fatalf("remove n2: %v", err)
		}
		joiner := joinerAt(t, t.TempDir(), "n3", older.AnchorKeyID())
		if err := joiner.AcceptPushedLedger("n2", KeyID(trustPublic("n2")), older.TrustLedger()); err != nil {
			t.Fatalf("setup: the removed member's prefix was refused: %v", err)
		}
		if err := joiner.AcceptPushedLedger("n1", KeyID(trustPublic("n1")), leader.State().TrustLedger()); err != nil {
			t.Fatalf("the leader's push was refused: %v", err)
		}
		refused(t, joiner, "n2", "after the leader's longer push")
	})

	t.Run("a restart from a snapshot taken before the removal", func(t *testing.T) {
		leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
		follower, fcfg := joinSecond(t, leader)
		addr := fcfg.Listener.Addr().String()
		commitMember(t, leader, "n4", MemberActive)
		awaitApplied(t, follower, leader.State().StateSeq)
		if err := follower.TakeSnapshot(); err != nil {
			t.Fatalf("snapshot on the follower: %v", err)
		}
		if _, err := proposeRemoval(leader, "n4"); err != nil {
			t.Fatalf("remove n4: %v", err)
		}
		awaitApplied(t, follower, leader.State().StateSeq)
		dir := follower.cfg.Dir
		if err := follower.Close(); err != nil {
			t.Fatal(err)
		}
		if err := leader.Close(); err != nil {
			t.Fatal(err)
		}
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		cfg := quickRaft(t, dir, "n2")
		_ = cfg.Listener.Close()
		cfg.Listener, cfg.Bootstrap, cfg.VerifyKeys = listener, false, true
		restarted := openOrFail(t, cfg)
		applied := restarted.State()
		if row, held := applied.memberIndex("n4"); !held || applied.Members[row].State == MemberRemoved {
			t.Fatal("the restarted member applied the removal already: the test proves nothing")
		}
		if _, known := restarted.KeyOf("n4"); known || restarted.KnownKey(KeyID(trustPublic("n4"))) {
			t.Error("the restarted member still believes the key of n4, which its own log revoked")
		}
		refused(t, restarted, "n4", "restarted before the cluster reached it")
	})
}
