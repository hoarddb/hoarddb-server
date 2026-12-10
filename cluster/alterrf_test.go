package cluster

import (
	"bytes"
	"strings"
	"testing"
)

// alterState is members n1..n3 (active voters) and database "app" (id 1) at rf, every member holding
// the committed SEEDED bit of every slot, so nothing is copying.
func alterState(t testing.TB, rf int32) ClusterState {
	t.Helper()
	var st ClusterState
	fsmApply(t, &st, CommandBootstrap, fsmBootstrapBody("n1"))
	for _, id := range []string{"n2", "n3"} {
		fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody(id, 1, id+":1", false))
		fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody(id, "active"))
		fsmApply(t, &st, CommandSetVoters, fsmVotersBody(id, true))
	}
	fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("app", st.NextDatabaseID, rf))
	full := bytes.Repeat([]byte{0xFF}, seedBitmapBytes)
	for _, id := range []string{"n1", "n2", "n3"} {
		fsmApply(t, &st, CommandSeeded, fsmNodeBitsBody(id, 1, full))
	}
	return st
}

// alterRefused applies ALTER_DATABASE of database 1 to rf at the current state_seq and demands a
// refusal with code that left the state byte for byte as it was.
func alterRefused(t *testing.T, st ClusterState, rf int32, code Code, fragments ...string) {
	t.Helper()
	before := fsmEncoded(t, st)
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandAlterDatabase, BaseSeq: uint64(st.StateSeq), Body: fsmDoc(fsmI64("id", 1), fsmI32("rf", rf))})
	fsmWantCode(t, err, code)
	for _, fragment := range fragments {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("refusal %q does not contain %q", err, fragment)
		}
	}
	if !bytes.Equal(before, fsmEncoded(t, st)) {
		t.Fatal("a refused alter changed the state")
	}
}

// TestAlterDatabaseAboveTheDataMembersIsRefusedByTheStateMachine: three active data members cannot hold
// five copies. [BREAK: delete the data-member bound in CheckAlterRF]
func TestAlterDatabaseAboveTheDataMembersIsRefusedByTheStateMachine(t *testing.T) {
	alterRefused(t, alterState(t, 1), 5, CodeRFUnsupported, "needs at least 5 active data members")
}

// TestAlterDatabaseBelowThreeVotersIsRefusedByTheStateMachine. [BREAK: delete the voter bound]
func TestAlterDatabaseBelowThreeVotersIsRefusedByTheStateMachine(t *testing.T) {
	st := alterState(t, 1)
	st.Voters = st.Voters[:2]
	alterRefused(t, st, 2, CodeRFUnsupported, "needs at least 3 voters")
}

// TestAlterDatabaseLoweringIsRefusedByTheStateMachine: a lower factor is refused at any state.
// [BREAK: let a lower factor through]
func TestAlterDatabaseLoweringIsRefusedByTheStateMachine(t *testing.T) {
	alterRefused(t, alterState(t, 3), 1, CodeInvalidArgument, "lowering it is not available yet")
}

// TestAlterDatabaseWhileAMemberIsNotActiveIsRefusedByTheStateMachine: down, leaving, and joining with a pair.
// [BREAK: refuse only a down member; BREAK: a joiner's bits never count]
func TestAlterDatabaseWhileAMemberIsNotActiveIsRefusedByTheStateMachine(t *testing.T) {
	for _, word := range []string{"down", "joining", "leaving"} {
		t.Run(word, func(t *testing.T) {
			st := alterState(t, 1)
			fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false)) // n4 is joining; D stays 3
			switch word {
			case "joining":
				// A joiner that already holds a pair of a database at replication factor 2 blocks the raise.
				fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("other", st.NextDatabaseID, 2))
				fsmApply(t, &st, CommandSeeded, fsmNodeBitsBody("n4", 2, fsmBitsAt(7)))
			case "down":
				fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n3", "down"))
			case "leaving":
				fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "active"))
				fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "leaving"))
			}
			alterRefused(t, st, 2, CodeUnavailable, "raise again once every member is active")
		})
	}
}

// TestAlterDatabaseDoesNotWaitForAJoinerThatHoldsNothing: a joining member with no committed bit is no
// copy of anything, and the raise is the way out for the joiner an RF 1 database holds (BUG-0933).
// [BREAK: refuse every joining member (the previous rule)]
func TestAlterDatabaseDoesNotWaitForAJoinerThatHoldsNothing(t *testing.T) {
	st := alterState(t, 1)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	// The empty pair a joiner reports for a replication factor 1 database is no data.
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBody("n4", 1, fsmBitsAt(7)))
	fsmApply(t, &st, CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmI32("rf", 2)))
	if st.Databases[0].RF != 2 {
		t.Fatalf("rf = %d, want 2", st.Databases[0].RF)
	}
}

// TestAlterDatabaseWhileCopiesLackTheirBitIsRefusedByTheStateMachine: the committed bits are in the
// state, so the apply can read them. [BREAK: delete the copying check]
func TestAlterDatabaseWhileCopiesLackTheirBitIsRefusedByTheStateMachine(t *testing.T) {
	st := fsmCluster(t) // database "app" at rf 2, n2 seeded for slots 5 and 6 only
	alterRefused(t, st, 3, CodeUnavailable, "still copying to its replication factor 2")
}

// TestAlterDatabaseRaisesAtApplyAndRepeatsAsANoOp: a clean raise commits; the same factor again is
// accepted and changes only state_seq's successor, not the factor.
func TestAlterDatabaseRaisesAtApplyAndRepeatsAsANoOp(t *testing.T) {
	st := alterState(t, 1)
	fsmApply(t, &st, CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmI32("rf", 2)))
	if st.Databases[0].RF != 2 {
		t.Fatalf("rf = %d, want 2", st.Databases[0].RF)
	}
	fsmApply(t, &st, CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmI32("rf", 2)))
	if st.Databases[0].RF != 2 {
		t.Fatalf("a repeat changed rf to %d", st.Databases[0].RF)
	}
}

// joinerWithPairs is alterState(rf 2) plus n4 joining with committed bits on app (a database at rf 2):
// a joiner that holds pairs.
func joinerWithPairs(t testing.TB) ClusterState {
	t.Helper()
	st := alterState(t, 2)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	fsmApply(t, &st, CommandSeeded, fsmNodeBitsBody("n4", 1, fsmBitsAt(7, 8, 9)))
	return st
}

func createRefused(t *testing.T, st ClusterState, name string, rf int32, storage string, fragments ...string) {
	t.Helper()
	before := fsmEncoded(t, st)
	body := fsmDoc(fsmStr("name", name), fsmI64("id", st.NextDatabaseID), fsmI32("rf", rf), fsmI64("schema_version", 1), fsmStr("storage", storage))
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(st.StateSeq), Body: body})
	fsmWantCode(t, err, CodeUnavailable)
	for _, fragment := range fragments {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("refusal %q does not contain %q", err, fragment)
		}
	}
	if !bytes.Equal(before, fsmEncoded(t, st)) {
		t.Fatal("a refused create changed the state")
	}
}

// TestCreateAtRF1WhileAJoinerHoldsPairsIsRefusedByTheStateMachine is the wedge probe in its fixed form:
// a joiner that pulled pairs of an rf 2 database, then a database at the default factor 1, left each
// refusal pointing at the other. The create is refused now, naming the joiner and the way out.
// [BREAK: delete the CheckCreateRF1 call in applyCreateDatabase]
func TestCreateAtRF1WhileAJoinerHoldsPairsIsRefusedByTheStateMachine(t *testing.T) {
	createRefused(t, joinerWithPairs(t), "scratch", 1, "disk", "n4 is joining", "'status seeding' on n4", "create database scratch { replication_factor: 2 }", "Nothing was created")
}

// TestCreateAtRF1OfAMemoryDatabaseWhileAJoinerHoldsPairsIsRefused: a memory database keeps one copy, so
// the text does not advise a factor it refuses.
func TestCreateAtRF1OfAMemoryDatabaseWhileAJoinerHoldsPairsIsRefused(t *testing.T) {
	createRefused(t, joinerWithPairs(t), "cache", 1, "memory", "memory database", "n4 is joining", "'status seeding' on n4")
}

// TestCreateIsNotBlockedByAJoinerThatHoldsNoPairsOrByAFactorOfTwo.
// [BREAK: refuse every create while any member is joining; BREAK: drop the rf != 1 early return]
func TestCreateIsNotBlockedByAJoinerThatHoldsNoPairsOrByAFactorOfTwo(t *testing.T) {
	empty := alterState(t, 2)
	fsmApply(t, &empty, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	fsmApply(t, &empty, CommandCreateDatabase, fsmCreateDatabaseBody("scratch", empty.NextDatabaseID, 1)) // an empty joiner does not block rf 1
	holding := joinerWithPairs(t)
	fsmApply(t, &holding, CommandCreateDatabase, fsmCreateDatabaseBody("wide", holding.NextDatabaseID, 2)) // rf 2 is never blocked
}

// TestSameFactorWhileAMemberIsDownIsANoOp: the resend of a relayed raise whose first attempt committed
// arrives as a same-factor command and must not be refused. [BREAK: delete the rf == current case]
func TestSameFactorWhileAMemberIsDownIsANoOp(t *testing.T) {
	st := alterState(t, 2)
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n3", "down"))
	if err := CheckAlterRF(st, st.Databases[0], 2); err != nil {
		t.Fatalf("the same factor with a member down was refused: %v", err)
	}
}

// TestADatabaseCreatedHereIsShownReadyButStillGatesARaise is BUG-1090: `describe database app` on a
// database just created at one copy must not say it is copying, but the raise gate must still wait for
// the first report. A raise let through before it would leave the new copy finding no bit anywhere,
// writing itself ready and empty, and losing the owner's writes of that window.
// [BREAK: give CopiesReadyOn the shown shortcut, or drop the no-rows or one-copy half of it]
func TestADatabaseCreatedHereIsShownReadyButStillGatesARaise(t *testing.T) {
	cluster := func(rf int32) ClusterState {
		var st ClusterState
		fsmApply(t, &st, CommandBootstrap, fsmBootstrapBody("n1"))
		for _, id := range []string{"n2", "n3"} {
			fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody(id, 1, id+":1", false))
			fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody(id, "active"))
			fsmApply(t, &st, CommandSetVoters, fsmVotersBody(id, true))
		}
		fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("app", st.NextDatabaseID, rf))
		return st
	}

	created := cluster(1)
	if ready, total := CopiesShownReady(created, created.Databases[0], BuildTable(created)); ready != total || total == 0 {
		t.Fatalf("a database just created at one copy is shown with %d of %d copies ready, so describe database app says it is copying", ready, total)
	}
	if ready, total := CopiesReady(created, created.Databases[0]); ready != 0 || total == 0 {
		t.Fatalf("the gate's count of a database no member has reported is %d of %d, want 0 ready", ready, total)
	}
	if err := CheckAlterRF(created, created.Databases[0], 2); err == nil {
		t.Fatal("a raise right after create was accepted before any member reported its copy: the new copy would write itself ready and empty")
	}

	// Once one member has reported, the database is shown by its bits: the members yet to report count
	// as copying, so the shortcut covers only the moment before the first report.
	fsmApply(t, &created, CommandSeeded, fsmNodeBitsBody("n1", created.Databases[0].ID, fsmBitsAt(7)))
	if ready, total := CopiesShownReady(created, created.Databases[0], BuildTable(created)); ready >= total {
		t.Fatalf("a database with one partial report is shown with %d of %d copies ready, want only the reported ones", ready, total)
	}

	// A database at two copies is never shown ready before its reports: its second copy may be copying.
	wide := cluster(2)
	if ready, total := CopiesShownReady(wide, wide.Databases[0], BuildTable(wide)); ready >= total {
		t.Fatalf("a database at two copies that no member has reported is shown with %d of %d copies ready", ready, total)
	}
}

// holdsPairsLinear is the logic holdsPairs had before the lookup was built once per call: kept as the
// oracle for TestHoldsPairsMatchesTheLinearSearch (a pure refactor has no failing-first test).
func holdsPairsLinear(state ClusterState, member string) bool {
	for _, row := range state.SeedBitmaps {
		if row.Node != member {
			continue
		}
		found := -1
		for i, database := range state.Databases {
			if database.ID == row.DBID {
				found = i
				break
			}
		}
		if found < 0 || state.Databases[found].RF < 2 {
			continue
		}
		for _, b := range row.Bits {
			if b != 0 {
				return true
			}
		}
	}
	return false
}

// holdsPairsManyState has many databases (mixed factors, one duplicated id, one row for an unknown
// database) and members whose rows cover each outcome.
func holdsPairsManyState(databases int) ClusterState {
	var st ClusterState
	for id := int64(1); id <= int64(databases); id++ {
		st.Databases = append(st.Databases, Database{ID: id, RF: int32(1 + id%3)})
	}
	st.Databases = append(st.Databases, Database{ID: 2, RF: 1}) // duplicate id: the first one wins
	set := bytes.Repeat([]byte{0xFF}, seedBitmapBytes)
	empty := make([]byte, seedBitmapBytes)
	for id := int64(1); id <= int64(databases); id++ {
		st.SeedBitmaps = append(st.SeedBitmaps,
			SeedBitmap{Node: "empty", DBID: id, Bits: empty},
			SeedBitmap{Node: "rf1only", DBID: id - id%3 + 3 + 1, Bits: empty},
		)
		if id%3 == 0 { // RF 1 databases only: bits there count for nothing
			st.SeedBitmaps = append(st.SeedBitmaps, SeedBitmap{Node: "rf1only", DBID: id, Bits: set})
		}
	}
	st.SeedBitmaps = append(st.SeedBitmaps,
		SeedBitmap{Node: "unknown", DBID: int64(databases) + 100, Bits: set},
		SeedBitmap{Node: "holder", DBID: int64(databases) - 1, Bits: set},
		SeedBitmap{Node: "lastbit", DBID: 1, Bits: append(make([]byte, seedBitmapBytes-1), 1)},
	)
	return st
}

func TestHoldsPairsMatchesTheLinearSearch(t *testing.T) {
	st := holdsPairsManyState(300)
	for _, member := range []string{"empty", "rf1only", "unknown", "holder", "lastbit", "absent"} {
		if got, want := holdsPairs(st, member), holdsPairsLinear(st, member); got != want {
			t.Errorf("holdsPairs(%q) = %v, the linear search says %v", member, got, want)
		}
	}
	// The cases above must not all agree on one answer, or the oracle proves nothing.
	if !holdsPairs(st, "holder") || holdsPairs(st, "rf1only") || holdsPairs(st, "unknown") {
		t.Fatal("fixture no longer separates holder, rf1only and unknown")
	}
}

func BenchmarkHoldsPairsManyDatabases(b *testing.B) {
	st := holdsPairsManyState(2000)
	for _, tc := range []struct {
		name string
		fn   func(ClusterState, string) bool
	}{{"lookup", holdsPairs}, {"linear", holdsPairsLinear}} {
		b.Run(tc.name, func(b *testing.B) {
			for range b.N {
				tc.fn(st, "rf1only")
			}
		})
	}
}
