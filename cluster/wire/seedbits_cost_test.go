package wire

import (
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// costState is a four-member cluster with n databases at RF 2 and n2's seed bits for the first
// slot of each, so the joiner has pairs to pull and some ready.
func costState(databases int) cluster.ClusterState {
	view := factsState(cluster.MemberJoining, 3)
	state := cluster.ClusterState{Epoch: 4, Members: view.Members, Voters: view.Voters}
	for i := range databases {
		state.Databases = append(state.Databases, cluster.Database{ID: int64(i + 1), Name: fmt.Sprintf("db%d", i), RF: 2})
		bits := make([]byte, storage.SlotCount/8)
		bits[0] = 0xff
		state.SeedBitmaps = append(state.SeedBitmaps, cluster.SeedBitmap{Node: "n2", DBID: int64(i + 1), Bits: bits})
	}
	return state
}

// TestTheActivationCountCostsNothingPerDatabaseInAllocations: the count runs on the unauthenticated
// health probe while a member joins, so the placement lookup is made once per slot and replication
// factor and not once per database. [BREAK: call table.Copies inside the per-database loop]
func TestTheActivationCountCostsNothingPerDatabaseInAllocations(t *testing.T) {
	few, many := costState(1), costState(100)
	allocs := func(state cluster.ClusterState) float64 {
		return testing.AllocsPerRun(5, func() { activationGap(state, "n2") })
	}
	if f, m := allocs(few), allocs(many); m > f+50 {
		t.Fatalf("the count allocates %.0f times at 100 databases and %.0f at 1: it does placement work per database", m, f)
	}
}

// TestTheViewCountEqualsTheStateCount: the health path reads the shared view, never a state copy,
// and must answer what the state would.
func TestTheViewCountEqualsTheStateCount(t *testing.T) {
	state := costState(7)
	view := cluster.MembershipView{Members: state.Members, Voters: state.Voters, Databases: state.Databases, SeedBitmaps: state.SeedBitmaps}
	want := activationGap(state, "n2")
	if want.Total == 0 || want.Missing == want.Total {
		t.Fatalf("the fixture counts %+v, and the test needs some ready and some missing", want)
	}
	if got := activationGapOfView(view, "n2"); got != want {
		t.Fatalf("the view counts %+v, the state %+v", got, want)
	}
}

func BenchmarkActivationCount1000Databases(b *testing.B) {
	state := costState(1000)
	for b.Loop() {
		activationGap(state, "n2")
	}
}
