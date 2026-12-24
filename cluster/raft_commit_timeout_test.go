package cluster

import (
	"testing"
	"time"
)

// TestTheRaftCommitTimeoutStaysAtItsDefault (BUG-1050): the vouched declaration read waits for the owner
// to apply a bump, and its wait (vouchWait) is sized as twice hashicorp/raft's CommitTimeout plus a pass.
// A node that lowered or raised the timeout would make that wait wrong without any test of the wait
// failing, so the value is pinned here and moving it is a measured change of its own.
func TestTheRaftCommitTimeoutStaysAtItsDefault(t *testing.T) {
	conf := libraryRaftConfig(RaftConfig{NodeID: "n1", HeartbeatTimeout: 150 * time.Millisecond, ElectionTimeout: 150 * time.Millisecond, LeaderLease: 75 * time.Millisecond})
	if conf.CommitTimeout != 50*time.Millisecond {
		t.Fatalf("a node's raft CommitTimeout is %v, want the library default of 50 ms that vouchWait is sized on (see cluster/wire/declvouch.go:vouchWait)", conf.CommitTimeout)
	}
}
