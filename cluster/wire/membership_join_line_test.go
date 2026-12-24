package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestAJoinersLineSaysWhatItWillHoldAndHowToFollowIt: on a cluster that holds data the line of a data
// joiner names the pairs it will hold, how many are ready and where to follow it, and says there is
// no cancel; a witness and an active member get the plain line. [BREAK: return joinLineBase from joinLine]
func TestAJoinersLineSaysWhatItWillHoldAndHowToFollowIt(t *testing.T) {
	state := factsState(cluster.MemberJoining, 3)
	state2 := cluster.ClusterState{Epoch: 4, Members: state.Members, Voters: state.Voters, Databases: state.Databases}
	row := state2.Members[1]
	line := joinLine(state2, row, "n2.example:4433", 3)
	total := activationGap(state2, "n2").Total
	if total == 0 {
		t.Fatalf("the fixture's joiner holds no pairs, so the test proves nothing")
	}
	for _, want := range []string{"Added n2@n2.example:4433 as a member: joining", "It will hold ", " pairs (0 ready now)", "'status seeding' on n2", "no cancel"} {
		if !strings.Contains(line, want) {
			t.Errorf("the line lacks %q:\n%s", want, line)
		}
	}
	// The same joiner with its first slot reported ready counts one.
	var first uint16
	for slot := range uint16(storage.SlotCount) {
		for _, copyOf := range reconcilePlacingTable(state2, "n2").Copies(slot, int(state2.Databases[0].RF)) {
			if copyOf.ID == "n2" {
				first = slot
			}
		}
		if first != 0 {
			break
		}
	}
	bits := make([]byte, storage.SlotCount/8)
	bits[first/8] |= 1 << (first % 8)
	state2.SeedBitmaps = []cluster.SeedBitmap{{Node: "n2", DBID: state2.Databases[0].ID, Bits: bits}}
	if got := joinLine(state2, row, "n2.example:4433", 3); !strings.Contains(got, "(1 ready now)") {
		t.Errorf("one reported pair is not counted:\n%s", got)
	}
	row.Witness = true
	if got := joinLine(state2, row, "n2.example:4433", 3); strings.Contains(got, "It will hold") {
		t.Errorf("a witness is told it will hold pairs:\n%s", got)
	}
}

// TestTheShortfallErrorNeverPrintsANilWrap: a shortfall with no cause prints no "%!w(<nil>)".
// [BREAK: wrap errors.Join(nil) in the empty branch of shortfallError]
func TestTheShortfallErrorNeverPrintsANilWrap(t *testing.T) {
	err := shortfallError(5, 1, shortfall{need: 2, rf: 2, answers: 1, live: 2, fromEpoch: 3})
	if strings.Contains(err.Error(), "%!w") || strings.Contains(err.Error(), "<nil>") {
		t.Fatalf("the error prints a nil wrap: %v", err)
	}
}
