package cluster

import (
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
)

// TestTheMembershipViewCopiesNothingAtAnyDatabaseCount: [admission review finding F3: the health
// answer reads the membership facts on every call, and /health and /ready answer anyone who can
// reach the port. The read must not copy the applied state: a whole copy takes every seed bitmap,
// 1 KiB per member per database (3.3 MB at 1,000 databases). The view hands back the members, the
// voters and the databases the state holds, and allocates nothing however many databases and
// bitmaps there are]. Red while the view is built from Raft.State().
func TestTheMembershipViewCopiesNothingAtAnyDatabaseCount(t *testing.T) {
	const databases = 32
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	propose := func(kind byte, body []byte) {
		t.Helper()
		if _, err := r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(r.State().StateSeq), Body: trustSigned(r.State(), kind, body)}); err != nil {
			t.Fatalf("committing command %#x: %v", kind, err)
		}
	}
	for range databases {
		id := r.State().NextDatabaseID
		propose(CommandCreateDatabase, fsmCreateDatabaseBody(fmt.Sprintf("db%d", id), id, 1))
		propose(CommandSeeded, fsmNodeBitsBody("n1", id, fsmBitsAt(7)))
	}
	state := r.State()
	if len(state.SeedBitmaps) != databases || len(state.Databases) != databases {
		t.Fatalf("the state holds %d databases and %d seed bitmaps, and the test needs %d of each to prove anything", len(state.Databases), len(state.SeedBitmaps), databases)
	}

	var view MembershipView
	// A copy of the state allocates once per bitmap at least, so it cannot hide in the average.
	if allocs := testing.AllocsPerRun(200, func() { view = r.MembershipView() }); allocs != 0 {
		t.Errorf("reading the membership view allocates %.0f times with %d databases, want none: it runs on every unauthenticated health probe", allocs, databases)
	}
	if !reflect.DeepEqual(view.Members, state.Members) || !slices.Equal(view.Voters, state.Voters) || !slices.Equal(view.Databases, state.Databases) {
		t.Errorf("the view holds members %v, voters %v, databases %v; the applied state holds %v, %v, %v",
			view.Members, view.Voters, view.Databases, state.Members, state.Voters, state.Databases)
	}
}

// TestTheMembershipViewIsNeverWrittenUnderAReader: [GUARD the invariant the shared view rests on:
// the applied state is copy-on-write (ApplyCommand clones before it changes anything, the FSM
// swaps the state whole), so the members, voters and databases a reader was handed are never
// written again. Readers walk every field of the view, outside the lock, while every command kind
// that touches one of the three slices commits: REGISTER_MEMBER, SET_MEMBER_STATE (plain and the
// replace form), SET_VOTERS, REMOVE_MEMBER, CREATE_DATABASE, ALTER_DATABASE, BUMP_SCHEMA and
// DROP_DATABASE]. Run with -race, where it is the detector that fails it. Guard-only: green on the
// shared view. BREAK: make ClusterState.clone share Members, Voters or Databases with its source.
func TestTheMembershipViewIsNeverWrittenUnderAReader(t *testing.T) {
	const rounds, readers = 25, 4
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	stop := make(chan struct{})
	var reading sync.WaitGroup
	walked := make([]int, readers)
	for reader := range readers {
		reading.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				view := r.MembershipView()
				for _, member := range view.Members {
					walked[reader] += len(member.ID) + len(member.DataAddr) + len(member.Suffrage) + int(member.State) + int(member.Incarnation)
				}
				for _, voter := range view.Voters {
					walked[reader] += len(voter)
				}
				for _, database := range view.Databases {
					walked[reader] += len(database.Name) + int(database.RF) + int(database.SchemaVersion)
				}
			}
		})
	}
	commits := 0
	propose := func(kind byte, body []byte) {
		t.Helper()
		if _, err := r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(r.State().StateSeq), Body: trustSigned(r.State(), kind, body)}); err != nil {
			close(stop)
			reading.Wait()
			t.Fatalf("committing command %#x (commit %d): %v", kind, commits+1, err)
		}
		commits++
	}
	for round := range rounds {
		member := fmt.Sprintf("m%d", round)
		propose(CommandRegisterMember, fsmRegisterBody(member, 1, member+":1", false))
		propose(CommandSetMemberState, fsmSetMemberStateBody(member, "active"))
		propose(CommandSetVoters, fsmVotersBody(member, true))
		database := r.State().NextDatabaseID
		propose(CommandCreateDatabase, fsmCreateDatabaseBody(fmt.Sprintf("db%d", database), database, 1))
		propose(CommandAlterDatabase, fsmDoc(fsmI64("id", database), fsmI32("rf", 1)))
		propose(CommandBumpSchema, fsmDoc(fsmI64("db_id", database), fsmI64("from", 1), fsmI64("to", 2)))
		propose(CommandSetMemberState, fsmSetMemberStateBody(member, "down"))
		propose(CommandSetMemberState, fsmReplaceBody(member, 2, true))
		propose(CommandSetVoters, fsmVotersBody(member, false))
		propose(CommandDropDatabase, fsmDoc(fsmI64("id", database), fsmI64("schema_version", 2)))
		propose(CommandSetMemberState, fsmSetMemberStateBody(member, "active"))
		propose(CommandSetMemberState, fsmSetMemberStateBody(member, "down"))
		propose(CommandSetMemberState, fsmSetMemberStateBody(member, "dead"))
		propose(CommandRemoveMember, fsmDoc(fsmStr("id", member)))
	}
	close(stop)
	reading.Wait()
	for reader, sum := range walked {
		if sum == 0 {
			t.Errorf("reader %d walked nothing in %d commits, so the test proved nothing", reader, commits)
		}
	}
}
