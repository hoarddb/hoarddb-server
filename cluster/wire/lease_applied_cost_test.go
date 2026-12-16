package wire

import (
	"context"
	"fmt"
	"testing"
)

// TestTheLeasePathReadsTheAppliedStateWithoutACopy (A0a review, F2): leaseApplied runs once
// per renewal round on every node and once per grant on the leader (control's Lowering, before
// VerifyLeader). It reads three facts of the applied state, so it must read them in place: a clone of
// the state copies every member, database and seed bitmap (about 3.3 MB at 1,000 databases), which
// made the lease path O(databases) per round. It must allocate nothing, at any database count, and
// answer what the state says.
// [BREAK: read the three facts from n.raft.State() again]
func TestTheLeasePathReadsTheAppliedStateWithoutACopy(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	ctx := context.Background()
	for i := range 20 {
		if _, err := node.CreateDatabaseRF(ctx, fmt.Sprintf("lease%d", i), 1); err != nil {
			t.Fatal(err)
		}
	}
	state := node.raft.State()
	want := leaseApplied{
		StateSeq: state.StateSeq, LoweredSeq: state.PriorStopBoundSeq,
		SelfServing: rowServing(state, node.cfg.NodeID), OwnChangeSeq: node.cl.ownRow.changeSeq.Load(),
	}
	if got := node.leaseApplied(); got != want {
		t.Fatalf("leaseApplied answers %+v, the applied state %+v", got, want)
	}
	if !want.SelfServing {
		t.Fatalf("the fixture's own row is not serving (%+v); the test needs one that is", want)
	}
	if allocs := testing.AllocsPerRun(20, func() { node.leaseApplied() }); allocs != 0 {
		t.Fatalf("leaseApplied allocates %.0f times per call: it copies the applied state", allocs)
	}
}
