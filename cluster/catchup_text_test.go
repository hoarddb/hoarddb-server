package cluster

import (
	"strings"
	"testing"
)

// TestCatchUpStatusNamesWhatIsMissingAndTheFix (BUG-1046): the Catch-up line says "0 pairs
// behind" only when the member has checked and nothing is behind, held or seeding; otherwise it
// names each count and ends with the risk and the fix.
func TestCatchUpStatusNamesWhatIsMissingAndTheFix(t *testing.T) {
	const notSafe = ". Stopping another node now can lose writes acknowledged with one copy; wait until this reads 0 pairs behind (run 'status' again)"
	cases := []struct {
		name  string
		state CatchUp
		want  string
	}{
		{"caught up", CatchUp{Checked: true}, "0 pairs behind"},
		{"the RU-6 run", CatchUp{PairsBehind: 5383, Checked: true}, "5383 pairs of this node's copies are behind their owners" + notSafe},
		{"one pair", CatchUp{PairsBehind: 1, Checked: true}, "1 pair of this node's copies is behind its owner" + notSafe},
		{"not checked yet", CatchUp{}, "this node has not checked its copies since it started" + notSafe},
		{"held only", CatchUp{Held: 2, Checked: true}, "2 pairs this node owns are held until it has caught up to their copies" + notSafe},
		{"one held", CatchUp{Held: 1, Checked: true}, "1 pair this node owns is held until it has caught up to its copies" + notSafe},
		{"seeding only", CatchUp{Seeding: 1, Checked: true}, "1 pair is still being copied to this node (run 'status seeding')" + notSafe},
		{"everything", CatchUp{PairsBehind: 12, Held: 3, Seeding: 40},
			"this node has not checked its copies since it started; 12 pairs of this node's copies are behind their owners; " +
				"3 pairs this node owns are held until it has caught up to their copies; 40 pairs are still being copied to this node (run 'status seeding')" + notSafe},
	}
	for _, tc := range cases {
		if got := CatchUpStatus(tc.state); got != tc.want {
			t.Errorf("%s:\n got  %s\n want %s", tc.name, got, tc.want)
		}
		if caughtUp := tc.state.CaughtUp(); caughtUp != (tc.want == "0 pairs behind") {
			t.Errorf("%s: CaughtUp() = %t and the words are %q", tc.name, caughtUp, tc.want)
		}
	}
}

// TestStatusNamesTheMemberAPairWaitsFor: a node whose pairs wait for a down member names the
// member and the time left, and the wait is not counted in the held-until-caught-up clause.
// The stopping warning stays.
func TestStatusNamesTheMemberAPairWaitsFor(t *testing.T) {
	const notSafe = ". Stopping another node now can lose writes acknowledged with one copy; wait until this reads 0 pairs behind (run 'status' again)"
	many := CatchUp{Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000, Checked: true}
	wantMany := "1357 pairs this node owns wait for n1, which is down: they open when n1 is back, or without it in 8m40s" + notSafe
	if got := CatchUpStatus(many); got != wantMany {
		t.Fatalf("waiting pairs:\n got  %s\n want %s", got, wantMany)
	}
	if many.CaughtUp() {
		t.Fatal("a node whose pairs wait for a down member is not caught up")
	}
	one := CatchUp{Waiting: 1, WaitingFor: "n1", WaitingLeftMS: 520000, Checked: true}
	wantOne := "1 pair this node owns waits for n1, which is down: it opens when n1 is back, or without it in 8m40s" + notSafe
	if got := CatchUpStatus(one); got != wantOne {
		t.Fatalf("one waiting pair:\n got  %s\n want %s", got, wantOne)
	}
	if got := CatchUpStatus(CatchUp{Waiting: 2, WaitingFor: "n1", WaitingLeftMS: 1000, Held: 3, Checked: true}); !strings.Contains(got, "3 pairs this node owns are held until it has caught up to their copies; 2 pairs this node owns wait for n1") {
		t.Fatalf("waiting and held together:\n got %s", got)
	}
	if got := CatchUpStatus(CatchUp{Waiting: 1, WaitingFor: "n1", WaitingLeftMS: 520000}); !strings.Contains(got, "this node has not checked its copies since it started") || !strings.Contains(got, "1 pair this node owns waits for n1") {
		t.Fatalf("waiting before checked:\n got %s", got)
	}
}

// TestStatusNamesEveryMemberPairsWaitFor: when pairs wait for different down members, status
// names each member with its own pair count and time left, so no pair is reported under another
// member and each count falls as that member's pairs open.
func TestStatusNamesEveryMemberPairsWaitFor(t *testing.T) {
	const notSafe = ". Stopping another node now can lose writes acknowledged with one copy; wait until this reads 0 pairs behind (run 'status' again)"
	state := CatchUp{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingLeftMS: 300000,
		WaitingMembers: []WaitingMember{
			{Member: "n2", Pairs: 1, LeftMS: 300000},
			{Member: "n1", Pairs: 1, LeftMS: 600000},
		}}
	want := "1 pair this node owns waits for n2, which is down: it opens when n2 is back, or without it in 5m0s; " +
		"1 pair this node owns waits for n1, which is down: it opens when n1 is back, or without it in 10m0s" + notSafe
	if got := CatchUpStatus(state); got != want {
		t.Fatalf("two waiting members:\n got  %s\n want %s", got, want)
	}
}
