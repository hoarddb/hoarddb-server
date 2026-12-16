package server

import (
	"strings"
	"testing"
)

// TestARestartedFounderWhoseStateHasNotLoadedIsNotToldItStartedANewCluster: [BUG-1122 a node with
// no seeds that reopens a ring directory before its cluster state is loaded is not told it minted
// a cluster]. The founder of a cluster with a second voter has no Raft snapshot until the first
// tick, so at a restart its state is empty until a leader reaches it: the start used to pass
// members 0 and state_seq 0, which is what the founder's own log showed on 2026-12-10 (the
// warning a second time, and cluster_identity "none yet", then normal service in the cluster it
// founded). The state's sequence cannot tell that restart from a fresh mint, which also reads 0
// before its bootstrap applies; the open itself can, so the start passes what it did instead.
func TestARestartedFounderWhoseStateHasNotLoadedIsNotToldItStartedANewCluster(t *testing.T) {
	notice, fix := ringStartNotice(false, false, 0, "node-1", "192.0.2.1:4433")
	if strings.Contains(notice, "started a new cluster") {
		t.Errorf("a founder restarting before its state loaded (members 0, state_seq 0) is told %q: it started no cluster at this start", notice)
	}
	if strings.Contains(fix, "restart with an empty data directory") {
		t.Errorf("the fix tells the operator of a restarting founder to %q, which would delete the founder's copy of the cluster", fix)
	}
	if fresh, _ := ringStartNotice(false, true, 1, "node-1", "192.0.2.1:4433"); !strings.Contains(fresh, "started a new cluster") {
		t.Errorf("a freshly minted cluster (members 1, state_seq 1) gets notice %q, want the new-cluster warning", fresh)
	}
}

// TestARestartedFoundersIdentityLineNeverTellsItToBeJoined: [BUG-1122 the cluster_identity of a
// start-up line names the identity the node's directory recorded when its live state has not
// loaded, and the waiting-to-be-joined sentence is left to a node that is joining]. `status`
// reads the identity once the node serves, so a start-up line that has no live identity yet must
// not claim the node holds no cluster.
func TestARestartedFoundersIdentityLineNeverTellsItToBeJoined(t *testing.T) {
	for _, tc := range []struct {
		name    string
		live    string
		onDisk  string
		joining bool
		want    []string
		notWant []string
	}{
		{"live state and directory agree", "SHA256:9c42", "SHA256:9c42", false, []string{"SHA256:9c42"}, nil},
		{"live state wins over an older directory", "SHA256:live", "SHA256:disk", false, []string{"SHA256:live"}, []string{"SHA256:disk"}},
		{"restart whose state has not loaded", "", "SHA256:9c42", false, []string{"SHA256:9c42"}, []string{"waiting to be joined", "none yet"}},
		{"a node that is not joining and holds no identity", "", "", false, []string{"not loaded"}, []string{"waiting to be joined", "none yet"}},
		{"a joining node with no cluster", "", "", true, []string{"waiting to be joined"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := clusterIdentityText(tc.live, tc.onDisk, tc.joining)
			for _, want := range tc.want {
				if !strings.Contains(text, want) {
					t.Errorf("identity text %q does not contain %q", text, want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(text, notWant) {
					t.Errorf("identity text %q contains %q", text, notWant)
				}
			}
		})
	}
}
