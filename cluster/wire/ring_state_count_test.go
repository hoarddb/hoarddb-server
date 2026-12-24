package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestMembersGaugeCountsEveryState: every state is counted under its own key, none is dropped.
func TestMembersGaugeCountsEveryState(t *testing.T) {
	var members []cluster.Member
	for state := cluster.MemberJoining; state <= cluster.MemberRemoved; state++ {
		for range int(state) {
			members = append(members, cluster.Member{State: state})
		}
	}
	counts := countMemberStates(members)
	for state := cluster.MemberJoining; state <= cluster.MemberRemoved; state++ {
		if counts[state] != int(state) {
			t.Errorf("state %s counted %d, want %d", state, counts[state], int(state))
		}
	}
}
