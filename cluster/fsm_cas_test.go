package cluster

import (
	"errors"
	"strings"
	"testing"
)

func casRefusal(t *testing.T, st *ClusterState, kind byte, body []byte, want Code) {
	t.Helper()
	before := fsmEncoded(t, *st)
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(st.StateSeq), Body: body})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != want {
		t.Fatalf("kind 0x%02x: %v, want a %s refusal", kind, err, want)
	}
	if string(before) != string(fsmEncoded(t, *st)) {
		t.Fatalf("a refused command changed the state")
	}
}

func TestCreateDatabaseAppliesTheNamePolicyInTheFSM(t *testing.T) {
	st := fsmCluster(t)
	for name, want := range map[string]Code{
		"_system": CodeReservedName, "..": CodeInvalidArgument, "a/b": CodeInvalidArgument,
		"nul\x00": CodeInvalidArgument, strings.Repeat("d", 256): CodeInvalidArgument,
	} {
		body := fsmCreateDatabaseBody(name, st.NextDatabaseID, 1)
		casRefusal(t, &st, CommandCreateDatabase, body, want)
	}
	fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody(strings.Repeat("d", 255), st.NextDatabaseID, 1))
}

func TestCreateDatabaseRefusesMoreCopiesThanRankedDataMembers(t *testing.T) {
	st := fsmCluster(t)
	casRefusal(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("big", st.NextDatabaseID, 4), CodeRFUnsupported)
	casRefusal(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("huge", st.NextDatabaseID, 1<<30), CodeRFUnsupported)
	fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("three", st.NextDatabaseID, 3))
}

// TestSetMemberStateIsACompareAndSet: a replay of a change finds the member in another state
// and is refused, so a retried proposal cannot undo a newer one.
func TestSetMemberStateIsACompareAndSet(t *testing.T) {
	st := fsmCluster(t)
	down := fsmDoc(fsmStr("id", "n3"), fsmStr("state", "down"), fsmStr("expect_state", "active"))
	fsmApply(t, &st, CommandSetMemberState, down)
	casRefusal(t, &st, CommandSetMemberState, down, CodeConflict) // down already
	// n3 comes back through a replace: older incarnation refused, newer applied with its bits cleared.
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n3"), fsmStr("state", "joining"), fsmI64("incarnation", 2), fsmBool("clear_bits", true), fsmStr("expect_state", "down")))
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n3"), fsmStr("state", "active"), fsmStr("expect_state", "joining")))
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBodyAt("n3", 2, 1, fsmBitsAt(9))) // n3 is at incarnation 2 after the replace
	// The replace replayed after the re-seed would clear n3's bits again: it is refused.
	replay := fsmDoc(fsmStr("id", "n3"), fsmStr("state", "joining"), fsmI64("incarnation", 3), fsmBool("clear_bits", true), fsmStr("expect_state", "down"))
	casRefusal(t, &st, CommandSetMemberState, replay, CodeConflict)
	if len(st.SeedBitmaps) == 0 {
		t.Fatal("the re-seeded bits were cleared")
	}
}

func TestSetSettingIsACompareAndSet(t *testing.T) {
	st := fsmCluster(t)
	was := st.Settings.DeadMs
	move := fsmDoc(fsmStr("key", "dead_ms"), fsmI64("value", 1234), fsmI64("expect_value", was))
	fsmApply(t, &st, CommandSetSetting, move)
	casRefusal(t, &st, CommandSetSetting, move, CodeConflict)
	casRefusal(t, &st, CommandSetSetting, fsmDoc(fsmStr("key", "stale_reads"), fsmBool("value", true), fsmBool("expect_value", true)), CodeConflict)
	casRefusal(t, &st, CommandSetSetting, fsmDoc(fsmStr("key", "probe_failures"), fsmI32("value", 5), fsmI32("expect_value", 99)), CodeConflict)
	fsmApply(t, &st, CommandSetSetting, fsmDoc(fsmStr("key", "stale_reads"), fsmBool("value", true), fsmBool("expect_value", false)))
	fsmApply(t, &st, CommandSetSetting, fsmDoc(fsmStr("key", "dead_ms"), fsmI64("value", 99)))
}

// TestADeadCommandStampedFromTheDownRowIsRefusedOnceTheMemberIsJoining pins the apply half of
// BUG-0936: the stage-2 proposal carries expect_state=down and the incarnation of the down row,
// so after a replace made the row joining the command is refused instead of committing dead.
func TestADeadCommandStampedFromTheDownRowIsRefusedOnceTheMemberIsJoining(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n3"), fsmStr("state", "down"), fsmStr("expect_state", "active")))
	incarnation := st.Members[2].Incarnation
	dead := fsmDoc(fsmStr("id", "n3"), fsmStr("state", "dead"), fsmStr("expect_state", "down"), fsmI64("incarnation", incarnation))
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n3"), fsmStr("state", "joining"), fsmI64("incarnation", incarnation+1), fsmBool("clear_bits", true), fsmStr("expect_state", "down")))
	casRefusal(t, &st, CommandSetMemberState, dead, CodeConflict)
	if st.Members[2].State != MemberJoining {
		t.Fatalf("n3 is %s, want joining", st.Members[2].State)
	}
}

// TestSeededFromAnOlderIncarnationIsRefusedAfterAClear pins the apply half of the stale-report
// weakness: a SEEDED built for an earlier life of a member, applied at a fresh state_seq after a
// replace cleared that member's bits, is refused and sets nothing. The relay stamps BaseSeq
// again on STATE_MOVED and never touches the body, so the sequence cannot tell this report from
// a current one; the incarnation in the body is what names the life it was built for.
func TestSeededFromAnOlderIncarnationIsRefusedAfterAClear(t *testing.T) {
	st := fsmCluster(t)
	old := fsmNodeBitsBodyAt("n2", 1, 1, fsmBitsAt(7))
	fsmApply(t, &st, CommandSeeded, old)
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "down"), fsmStr("expect_state", "active")))
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "joining"), fsmI64("incarnation", 2), fsmBool("clear_bits", true), fsmStr("expect_state", "down")))
	for _, row := range st.SeedBitmaps {
		if row.Node == "n2" {
			t.Fatalf("the replace left n2 a bitmap row: %v", row)
		}
	}
	for kind, name := range map[byte]string{CommandSeeded: "SEEDED", CommandRetire: "RETIRE"} {
		casRefusal(t, &st, kind, old, CodeConflict)
		for _, row := range st.SeedBitmaps {
			if row.Node == "n2" {
				t.Fatalf("a %s from incarnation 1 set n2's bits again at incarnation 2", name)
			}
		}
	}
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBodyAt("n2", 2, 1, fsmBitsAt(7)))
}

// resumeBody is SET_MEMBER_STATE{joining, incarnation, clear_bits, expect_state: from}: what a
// resumed replace commits for a row that is joining.
func resumeBody(id string, incarnation int64, from string, clear bool) []byte {
	elems := [][]byte{fsmStr("id", id), fsmStr("state", "joining"), fsmI64("incarnation", incarnation), fsmStr("expect_state", from)}
	if clear {
		elems = append(elems, fsmBool("clear_bits", true))
	}
	return fsmDoc(elems...)
}

// TestAJoiningRowMovesToANewerIncarnationOnlyByAResumedReplace: a joiner whose ring directory was
// lost again comes back from joining to joining at a newer incarnation with its bits cleared, and
// then a SEEDED of the life the clear ended is refused. Nothing else moves an incarnation from
// joining: an equal or older one, a command that clears nothing or names no state to compare, and
// a member in another state are all refused; a down member's replace behaves as before.
// [BREAK: allow the move without the clear_bits or expect_state test, or without the equal-incarnation refusal.]
func TestAJoiningRowMovesToANewerIncarnationOnlyByAResumedReplace(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "down"), fsmStr("expect_state", "active")))
	fsmApply(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "joining"), fsmI64("incarnation", 2), fsmBool("clear_bits", true), fsmStr("expect_state", "down")))
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBodyAt("n2", 2, 1, fsmBitsAt(7)))

	casRefusal(t, &st, CommandSetMemberState, resumeBody("n2", 2, "joining", true), CodeConflict)                                                                          // equal
	casRefusal(t, &st, CommandSetMemberState, resumeBody("n2", 1, "joining", true), CodeConflict)                                                                          // older
	casRefusal(t, &st, CommandSetMemberState, resumeBody("n2", 3, "joining", false), CodeConflict)                                                                         // clears nothing
	casRefusal(t, &st, CommandSetMemberState, fsmDoc(fsmStr("id", "n2"), fsmStr("state", "joining"), fsmI64("incarnation", 3), fsmBool("clear_bits", true)), CodeConflict) // no expect_state
	casRefusal(t, &st, CommandSetMemberState, resumeBody("n3", 5, "active", true), CodeConflict)                                                                           // an active member
	if got, _ := fsmMember(st, "n2"); got.Incarnation != 2 {
		t.Fatalf("a refused command moved n2 to incarnation %d", got.Incarnation)
	}

	fsmApply(t, &st, CommandSetMemberState, resumeBody("n2", 3, "joining", true))
	row, _ := fsmMember(st, "n2")
	if row.Incarnation != 3 || row.State != MemberJoining {
		t.Fatalf("the resumed replace left n2 %s at incarnation %d, want joining at 3", row.State, row.Incarnation)
	}
	for _, bitmap := range st.SeedBitmaps {
		if bitmap.Node == "n2" {
			t.Fatalf("the resumed replace left n2 a bitmap row")
		}
	}
	casRefusal(t, &st, CommandSeeded, fsmNodeBitsBodyAt("n2", 2, 1, fsmBitsAt(7)), CodeConflict) // the life the clear ended
	casRefusal(t, &st, CommandSetMemberState, resumeBody("n2", 3, "joining", true), CodeConflict)
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBodyAt("n2", 3, 1, fsmBitsAt(7)))
}
