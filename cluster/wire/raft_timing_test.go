package wire

import (
	"testing"
	"time"
)

// TestTheRaftTimingsTheServerSetsAreTheLibraries: each of the three timers reaches the Raft
// config on its own, and an option left unset keeps the node's own 200 ms heartbeat and election
// and 100 ms lease. A node whose operator sets nothing therefore behaves as it always has; a
// setting the server passes is the library's. [BREAK: return the node's own lease in
// (*ClusterOptions).raftTimings whatever RaftLease holds]
func TestTheRaftTimingsTheServerSetsAreTheLibraries(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		options                    ClusterOptions
		heartbeat, election, lease time.Duration
	}{
		{"nothing set takes the node's own", ClusterOptions{}, 200 * time.Millisecond, 200 * time.Millisecond, 100 * time.Millisecond},
		{"each setting is its own timer", ClusterOptions{RaftHeartbeat: 3 * time.Second, RaftElection: 4 * time.Second, RaftLease: 1500 * time.Millisecond}, 3 * time.Second, 4 * time.Second, 1500 * time.Millisecond},
		{"one setting leaves the others", ClusterOptions{RaftElection: 400 * time.Millisecond}, 200 * time.Millisecond, 400 * time.Millisecond, 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			heartbeat, election, lease := tc.options.raftTimings()
			if heartbeat != tc.heartbeat || election != tc.election || lease != tc.lease {
				t.Errorf("the Raft timers are %v heartbeat, %v election and %v lease, want %v, %v and %v",
					heartbeat, election, lease, tc.heartbeat, tc.election, tc.lease)
			}
		})
	}
}
