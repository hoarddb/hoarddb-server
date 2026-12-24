package harness

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestMemberReportDoesNotReadAStalledNode: bug-1272, seed 865009794 without its schedule. A
// stalled node's cluster state stops moving, so the member list it holds says nothing about the
// cluster. n1 is stalled while its list still says n3 is down, n3 then returns, and the runner's
// report must come from a node that can hear the cluster.
func TestMemberReportDoesNotReadAStalledNode(t *testing.T) {
	const frozen, away, live = "n1", "n3", "n2"
	// P0 keeps dead_ms far off, so neither the partitioned nor the stalled node is committed dead.
	c := NewCluster(t, 3, Options{Timings: P0, JoinerActivation: true})
	stateOf := func(viewer, member string) cluster.MemberState {
		for _, m := range c.Node(viewer).State().Members {
			if m.ID == member {
				return m.State
			}
		}
		t.Fatalf("%s's member list has no %s: %s", viewer, member, c.memberStates())
		return 0
	}

	c.Partition([]string{away}, []string{frozen, live})
	c.Await(frozen+" to see "+away+" committed down", 40*time.Second, func() bool {
		return stateOf(frozen, away) == cluster.MemberDown
	})
	c.Stall(frozen, true)
	defer c.Stall(frozen, false) // a stalled node cannot close
	c.Heal()
	c.Await(live+" to see "+away+" active again", 40*time.Second, func() bool {
		return stateOf(live, away) == cluster.MemberActive
	})
	if got := stateOf(frozen, away); got != cluster.MemberDown {
		t.Fatalf("PRECONDITION NOT REACHED: the stalled %s was to hold %s as down, it holds %s", frozen, away, got)
	}

	r := &runner{c: c, killedNow: map[string]bool{}, stalledNow: map[string]bool{frozen: true}}
	report, down, ok := r.memberReport()
	if !ok {
		t.Fatalf("the report is %q with %v down, read from the stalled %s; %s sees %s active", report, down, frozen, live, away)
	}
	// A finding must carry what each node held, the frozen list included.
	views := r.memberViews()
	for _, want := range []string{"view of " + frozen + " (leader=", "stalled=true): ", away + "=down", "view of " + live + " (leader=", away + "=active"} {
		if !strings.Contains(views, want) {
			t.Errorf("the views are %q, want them to contain %q", views, want)
		}
	}
}
