package cluster

import (
	"os"
	"strings"
	"testing"

	hraft "github.com/hashicorp/raft"
)

// clampedRaftVersion is the hashicorp/raft release whose appendEntries the clamp was written
// against: a newer release may have fixed or moved the commit rule the clamp corrects.
const clampedRaftVersion = "v1.8.0"

// TestTheCommitClampWasWrittenAgainstThisRaftVersion fails on a hashicorp/raft upgrade, so the
// person who bumps it re-reads appendEntries and the decision record before the pin moves.
func TestTheCommitClampWasWrittenAgainstThisRaftVersion(t *testing.T) {
	goMod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	// The test binary carries no module list, so the pin is read from go.mod itself.
	if !strings.Contains(string(goMod), "github.com/hashicorp/raft "+clampedRaftVersion+"\n") {
		t.Fatalf("hashicorp/raft in go.mod is not %s, the version the commit clamp was reviewed against: check whether appendEntries in the new release still commits min(LeaderCommitIndex, last log index) (the comment on clampedTransport in raft_commit_clamp.go), keep or delete the clamp, then change clampedRaftVersion", clampedRaftVersion)
	}
}

func TestClampLeaderCommitKeepsOnlyWhatTheRequestVouchesFor(t *testing.T) {
	for name, tc := range map[string]struct {
		prev, entries, commit, want uint64
	}{
		"empty request past prev":  {prev: 7, entries: 0, commit: 8, want: 7},
		"entries cover the commit": {prev: 7, entries: 2, commit: 9, want: 9},
		"commit below the vouched": {prev: 7, entries: 2, commit: 5, want: 5},
		"commit past the entries":  {prev: 7, entries: 1, commit: 20, want: 8},
	} {
		t.Run(name, func(t *testing.T) {
			request := &hraft.AppendEntriesRequest{PrevLogEntry: tc.prev, Entries: make([]*hraft.Log, tc.entries), LeaderCommitIndex: tc.commit}
			clampLeaderCommit(request)
			if request.LeaderCommitIndex != tc.want {
				t.Fatalf("commit %d, want %d", request.LeaderCommitIndex, tc.want)
			}
		})
	}
}
