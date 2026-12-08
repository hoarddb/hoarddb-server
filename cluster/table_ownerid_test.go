package cluster

import "testing"

// OwnerID is Owner without the allocation: the scan gate relies on the two agreeing for every
// slot, factor and member state.
func TestTableOwnerIDMatchesOwner(t *testing.T) {
	states := []MemberState{MemberActive, MemberDown, MemberLeaving}
	for _, a := range states {
		for _, b := range states {
			tb := BuildTable(tableState(tableMember("node-a", a), tableMember("node-b", b), tableMember("node-c", MemberActive)))
			for slot := uint16(0); slot < tableSlots; slot += 97 {
				for rf := 0; rf <= 4; rf++ {
					want, wantOK := tb.Owner(slot, rf)
					got, gotOK := tb.OwnerID(slot, rf)
					if got != want.ID || gotOK != wantOK {
						t.Fatalf("states %v %v slot %d rf %d: OwnerID = %q,%v, Owner = %q,%v", a, b, slot, rf, got, gotOK, want.ID, wantOK)
					}
				}
			}
		}
	}
	if _, ok := BuildTable(tableThree()).OwnerID(tableSlots, 2); ok {
		t.Error("OwnerID of a slot outside the table reported an owner")
	}
}
