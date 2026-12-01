package cluster

import "testing"

// TestARefusedRaftAddLeavesNoCutJoin: [BUG-0971 review: AddJoiner recorded the node as a cut join
// before the library accepted it, and a refused add never cleared the entry, so a node this leader
// never sent state to was vouched for on a later join with the same key]. A node that is not the
// leader refuses the add; the entry must not exist afterwards.
func TestARefusedRaftAddLeavesNoCutJoin(t *testing.T) {
	cfg := quickRaft(t, t.TempDir(), "n2")
	cfg.Bootstrap = false
	notLeader := openOrFail(t, cfg)
	notLeader.ExpectJoinerKey("n9", trustPublic("n9"))
	if err := notLeader.AddJoiner("n9", "127.0.0.1:1"); err == nil {
		t.Fatal("SCENARIO NOT REACHED: a node that leads nothing accepted the add")
	}
	if keyID, cut := notLeader.CutJoin("n9"); cut {
		t.Fatalf("a refused add left n9 recorded as a cut join (key %q), so a later join would vouch for it", keyID)
	}
}

// TestAReenteredNodeIsNotAVouchedCutJoin: [BUG-0971 review: ReenterAsJoiner (replace-node) goes
// through AddJoiner and left a cut-join entry with an empty key, which vouched any operator key
// later]. The member row exists on this path, so the node is never a cut join.
func TestAReenteredNodeIsNotAVouchedCutJoin(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	_, cfg := joinSecond(t, leader)
	if err := leader.ReenterAsJoiner("n2", cfg.Listener.Addr().String()); err != nil {
		t.Fatalf("re-entering n2: %v", err)
	}
	if keyID, cut := leader.CutJoin("n2"); cut {
		t.Fatalf("a re-entered node is recorded as a cut join (key %q), which vouches any key", keyID)
	}
}

// TestAKeylessAddIsNotACutJoin: a cut-join entry with no key id would let the repeat skip the key
// comparison, so none is ever reported.
func TestAKeylessAddIsNotACutJoin(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	cfg := quickRaft(t, t.TempDir(), "n2")
	cfg.Bootstrap = false
	openOrFail(t, cfg)
	if err := leader.AddJoiner("n2", cfg.Listener.Addr().String()); err != nil {
		t.Fatalf("add: %v", err)
	}
	defer leader.EndJoin("n2")
	if keyID, cut := leader.CutJoin("n2"); cut {
		t.Fatalf("an add with no recorded key is a cut join (key %q)", keyID)
	}
}

// TestConfiguredNamesAnAddedServerOnly: Configured is what the join's vouch reads when this leader
// has no cut-join memory. It names a server the library's configuration holds and no other. The
// wire path that uses it (a leader that took over from the one that added the node) is not tested:
// it needs a leader change between the add and the repeat, and the new leader's orphan sweep
// removes the nonvoter within a heartbeat, so the window cannot be held open deterministically.
func TestConfiguredNamesAnAddedServerOnly(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	cfg := quickRaft(t, t.TempDir(), "n2")
	cfg.Bootstrap = false
	openOrFail(t, cfg)
	if err := leader.AddJoiner("n2", cfg.Listener.Addr().String()); err != nil {
		t.Fatalf("add: %v", err)
	}
	defer leader.EndJoin("n2")
	for id, want := range map[string]bool{"n1": true, "n2": true, "n3": false} {
		got, err := leader.Configured(id)
		if err != nil || got != want {
			t.Errorf("Configured(%q) = %v, %v; want %v", id, got, err, want)
		}
	}
}
