package cluster

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// The remove-node acceptance tests of the cluster package (the remove-node decisions note, section
// 9): what the applier does with a removal, and the texts of this package that name the verb.

// removeNodeApply proposes one SET_MEMBER_STATE for id and returns the refusal, if any.
func removeNodeApply(t *testing.T, st *ClusterState, id, word string) error {
	t.Helper()
	body := fsmDoc(fsmStr("id", id), fsmStr("state", word))
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandSetMemberState, BaseSeq: uint64(st.StateSeq), Body: trustSigned(*st, CommandSetMemberState, body)})
	return err
}

// TestAVoterIsNotMarkedRemovedWhileItStillVotes: [D3: the applier refuses removed for a member the
// state still lists as a voter, because the removal statement takes the vote first and a removed
// row that still votes would stay in every quorum count. The refusal names the member and the
// statement, and the state is untouched]. Red: the applier accepts removed from down. BREAK: drop
// the voter check.
func TestAVoterIsNotMarkedRemovedWhileItStillVotes(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n3", "down"))
	before := fsmEncoded(t, st)
	err := removeNodeApply(t, &st, "n3", "removed")
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != CodeConflict {
		t.Fatalf("removed for a voter answered %v, want a CONFLICT refusal", err)
	}
	for _, want := range []string{`node "n3"`, "votes", "'remove-node n3'"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal lacks %q: %s", want, refusal.Message)
		}
	}
	if string(fsmEncoded(t, st)) != string(before) {
		t.Fatal("a refused removal changed the state")
	}
}

// TestADownMemberThatDoesNotVoteIsMarkedRemovedWithALedgerEntry: [a down member that holds no vote
// becomes removed, its row stays as the record of the removal, the ledger gains one voter-signed
// LedgerRemove entry for it (so a ledger pushed to a joiner is longer than the removed member's own
// and its key is believed nowhere), and the slot table stops ranking it. The first form of this
// test pinned "no ledger entry"; that decision was reversed because it left a removed member's key
// believed on a node the cluster had not reached yet]. BREAK: write no LedgerRemove for the state
// change.
func TestADownMemberThatDoesNotVoteIsMarkedRemovedWithALedgerEntry(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "active"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "down"))
	ledger := len(st.Ledger)
	if err := removeNodeApply(t, &st, "n4", "removed"); err != nil {
		t.Fatalf("removed for a down non-voter: %v", err)
	}
	row, ok := fsmMember(st, "n4")
	if !ok || row.State != MemberRemoved {
		t.Fatalf("the row of n4 is %+v (present %v), want it kept and removed", row, ok)
	}
	if len(st.Ledger) != ledger+1 {
		t.Fatalf("the ledger grew from %d to %d entries, want one more for the removal", ledger, len(st.Ledger))
	}
	if last := st.Ledger[len(st.Ledger)-1]; last.Kind != LedgerRemove || last.ID != "n4" {
		t.Fatalf("the last ledger entry is %+v, want the removal of n4", last)
	}
	if slices.ContainsFunc(BuildTable(st).Members(), func(m Member) bool { return m.ID == "n4" }) {
		t.Fatal("the slot table still ranks the removed member")
	}
}

// TestRemoveMemberIsNoLongerACommand: [D5: nothing proposes REMOVE_MEMBER, so the kind and its
// applier are deleted and the byte stays unassigned; a body carrying it is refused as not a
// command, by the kind, before any field is read]. Red: the applier still runs and refuses the body
// for its signatures. BREAK: keep the applier.
func TestRemoveMemberIsNoLongerACommand(t *testing.T) {
	st := fsmCluster(t)
	const removeMemberKind = 0x04 // the retired CommandRemoveMember, spelled as the byte the build deletes the name of
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: removeMemberKind, BaseSeq: uint64(st.StateSeq), Body: fsmDoc(fsmStr("id", "n3"))})
	for _, want := range []string{"command kind 0x04 is not a command", "use 0x01-0x03, 0x05-0x07 or 0x0B-0x16"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("kind 0x04 answered %v, want it to say %q", err, want)
		}
	}
}

// TestTheVoterCapRefusalNamesRemoveNodeAndSaysLeaveIsNotThereYet: [D14: the promote refusal that
// today promises 'leave' and 'remove-node' "in the next release" names the one that exists, quotes
// it in the form the grammar parses, and says a live voter cannot yet be taken out]. Red: the text
// still says both arrive in the next release. BREAK: keep the old sentence.
func TestTheVoterCapRefusalNamesRemoveNodeAndSaysLeaveIsNotThereYet(t *testing.T) {
	text := voterCapRefusal("n4", 4, 3).Message
	for _, want := range []string{"promote n4 would make 4 voters and cluster.voters is 3", "'remove-node <node>'", "down or dead", "'replace-node <node> --with <node>@<addr> --key-id <key id>'"} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q: %s", want, text)
		}
	}
	for _, stale := range []string{"next release", "'remove-node <dead voter>'", "'leave <voter>'"} {
		if strings.Contains(text, stale) {
			t.Errorf("the refusal still says %q: %s", stale, text)
		}
	}
}

// TestFinalizeSkipsARemovedMember: [D17: a removed row is a tombstone that stays for good, and a
// finalize must not wait on it. The applier compares the committed members and the listed ones
// leaving removed rows out of both, so a plan that omits the row and a plan that lists it (the
// readiness plan of the upgrade note lists every committed row) both apply]. Red: the applier
// answers "node n4 is a member and was not checked" for the omitting plan. BREAK: compare removed rows.
func TestFinalizeSkipsARemovedMember(t *testing.T) {
	levels := StateRange{Min: 1, Max: 5, Writes: 1}
	for _, listsRemoved := range []bool{false, true} {
		st := cvState(t, 2, levels)
		cvApply(t, &st, levels, CommandRegisterMember, RegisterMemberBody(Member{ID: "n4", Incarnation: 1, DataAddr: "n4:1"}, fsmBitsAt(1), levels, nil))
		for _, word := range []string{"active", "down", "removed"} {
			cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n4", word))
		}
		listed := st.Members
		if !listsRemoved {
			listed = slices.DeleteFunc(slices.Clone(st.Members), func(m Member) bool { return m.State == MemberRemoved })
		}
		if _, err := cvTry(&st, levels, CommandSetClusterVersion, SetClusterVersionBody(2, 3, listed)); err != nil {
			t.Errorf("finalize with the removed row listed=%v: %v", listsRemoved, err)
		} else if st.ClusterVersion != 3 {
			t.Errorf("finalize with the removed row listed=%v left version %d", listsRemoved, st.ClusterVersion)
		}
	}
}
