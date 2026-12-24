package wire

import (
	"testing"
	"time"
)

// TestTheRaftTimingsTheServerSetsAreTheLibraries: each of the three timers reaches the Raft
// config on its own, and an option left unset takes config.DefaultClusterConfig's 400 ms heartbeat
// and election and 300 ms lease (raft-timings spec rung C, BUG-1127), so the documented default is the one
// a node runs; a setting the server passes is the library's. [BREAK: return the default lease in
// (*ClusterOptions).raftTimings whatever RaftLease holds]
func TestTheRaftTimingsTheServerSetsAreTheLibraries(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		options                    ClusterOptions
		heartbeat, election, lease time.Duration
	}{
		{"nothing set takes the documented defaults", ClusterOptions{}, 400 * time.Millisecond, 400 * time.Millisecond, 300 * time.Millisecond},
		{"each setting is its own timer", ClusterOptions{RaftHeartbeat: 3 * time.Second, RaftElection: 4 * time.Second, RaftLease: 1500 * time.Millisecond}, 3 * time.Second, 4 * time.Second, 1500 * time.Millisecond},
		{"one setting leaves the others", ClusterOptions{RaftElection: 500 * time.Millisecond}, 400 * time.Millisecond, 500 * time.Millisecond, 300 * time.Millisecond},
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
