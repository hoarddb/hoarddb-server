package cluster

import (
	"testing"
	"time"
)

// TestARestartedMemberBelievesItsWholeLogNotOnlyItsSnapshot: [admission spec S2a, the restart
// window of stateOnDisk. The library restores a restarted member's newest snapshot when it opens
// and applies nothing past it until a leader says what is committed, so the applied rows can be
// older than the node's own log. Here the member's snapshot predates a member that joined (n3)
// and a member whose row was removed (n4), both in the member's own log. Restarted with no leader
// to reach it, it must hold n3's key, or n3 leading the cluster could never reach it, and must not
// hold n4's, or a key the cluster has revoked admits its holder]. Red while the restored snapshot
// alone is believed once it holds any member.
func TestARestartedMemberBelievesItsWholeLogNotOnlyItsSnapshot(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	follower, fcfg := joinSecond(t, leader)
	addr := fcfg.Listener.Addr().String()
	commitMember(t, leader, "n4", MemberActive)
	awaitApplied(t, follower, leader.State().StateSeq)
	if err := follower.TakeSnapshot(); err != nil {
		t.Fatalf("snapshot on the follower: %v", err)
	}
	commitMember(t, leader, "n3", MemberActive)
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

	restarted := restartOnAddr(t, dir, "n2", addr)
	applied := restarted.State()
	if _, n4 := applied.memberIndex("n4"); !n4 {
		t.Fatalf("the restarted member did not restore the snapshot that names n4 (members %v): the test proves nothing", memberIDs(applied))
	}
	if _, n3 := applied.memberIndex("n3"); n3 {
		t.Fatal("the restarted member applied past its snapshot with no leader: the test proves nothing")
	}
	if got, known := restarted.KeyOf("n3"); !known || got != KeyID(trustPublic("n3")) {
		t.Fatalf("KeyOf(n3) = %q, %v on the restarted member: n3's row is in its own log after the snapshot", got, known)
	}
	if !restarted.KnownKey(KeyID(trustPublic("n3"))) {
		t.Fatal("the TLS layer of the restarted member does not know n3's key, which its own log commits")
	}
	if got, known := restarted.KeyOf("n4"); known {
		t.Fatalf("KeyOf(n4) = %q on the restarted member: its own log removed n4's row after the snapshot", got)
	}
	if restarted.KnownKey(KeyID(trustPublic("n4"))) {
		t.Fatal("the TLS layer of the restarted member still knows n4's key, which its own log revoked")
	}
}

// awaitApplied waits until r has applied state_seq seq.
func awaitApplied(t *testing.T, r *Raft, seq int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for r.State().StateSeq < seq {
		if time.Now().After(deadline) {
			t.Fatalf("%s applied state_seq %d of %d within 5s", r.cfg.NodeID, r.State().StateSeq, seq)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func memberIDs(st ClusterState) []string {
	ids := make([]string, 0, len(st.Members))
	for _, m := range st.Members {
		ids = append(ids, m.ID)
	}
	return ids
}
