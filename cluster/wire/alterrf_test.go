package wire

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

const alterDB = "app"

// alterFixture is members n1..n3 (voters, active) and database "app" at rf, every member holding
// the committed SEEDED bit of every slot, so nothing is copying.
func alterFixture(t *testing.T, rf int32) cluster.ClusterState {
	t.Helper()
	return alterFixtureBits(t, rf, func(string) []byte { return bytes.Repeat([]byte{0xFF}, 1024) })
}

// alterFixtureBits is alterFixture with the SEEDED bits each member reports chosen by the caller:
// the bits only ever set, so a partial row has to be the first report.
func alterFixtureBits(t *testing.T, rf int32, bitsOf func(member string) []byte) cluster.ClusterState {
	t.Helper()
	var st cluster.ClusterState
	self := bsonDoc(bsonStr("id", "n1"), bsonI64("incarnation", 1), bsonStr("data_addr", "n1:1"))
	apply(t, &st, cluster.CommandBootstrap, bsonDoc(bsonBin("cluster_id", bytes.Repeat([]byte{7}, 16)), bsonVersion(),
		bsoncore.AppendDocumentElement(nil, "self", self)))
	for _, id := range []string{"n2", "n3"} {
		register(t, &st, id, 1)
		setState(t, &st, id, "active")
		apply(t, &st, cluster.CommandSetVoters, bsonDoc(bsonStr("id", id), bsonBool("voting", true)))
	}
	apply(t, &st, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", alterDB), bsonI64("id", int64(reconDB)),
		bsonI32("rf", rf), bsonI64("schema_version", 1)))
	for _, id := range []string{"n1", "n2", "n3"} {
		apply(t, &st, cluster.CommandSeeded, seedBodyOf(st, id, bitsOf(id)))
	}
	return st
}

func wantRefusal(t *testing.T, err error, code cluster.Code, fragments ...string) {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != code {
		t.Fatalf("got %v, want a %v refusal", err, code)
	}
	for _, fragment := range fragments {
		if !strings.Contains(refusal.Message, fragment) {
			t.Errorf("refusal %q does not contain %q", refusal.Message, fragment)
		}
	}
	if !strings.Contains(refusal.Message, "Nothing was changed") {
		t.Errorf("refusal %q does not say nothing was changed", refusal.Message)
	}
}

// fixedState serves one state and records every proposal.
type fixedState struct {
	state     cluster.ClusterState
	proposals int
	bodies    [][]byte
}

func (f *fixedState) seams() alterSeams {
	return alterSeams{
		state: func() cluster.ClusterState { return f.state },
		propose: func(_ context.Context, body []byte) error {
			f.proposals++
			f.bodies = append(f.bodies, body)
			return nil
		},
	}
}

func alterOn(t *testing.T, st cluster.ClusterState, name string, rf int) (AlterResult, *fixedState, error) {
	t.Helper()
	fixed := &fixedState{state: st}
	result, err := alterDatabaseRF(context.Background(), fixed.seams(), name, rf)
	return result, fixed, err
}

// TestAlterDatabaseRFRaisesAtTheStateItChecked is the happy path: a raise from 1 to 2 proposes
// once, with the database id and the new factor.
func TestAlterDatabaseRFRaisesAtTheStateItChecked(t *testing.T) {
	st := alterFixture(t, 1)
	result, fixed, err := alterOn(t, st, alterDB, 2)
	if err != nil {
		t.Fatalf("raise refused: %v", err)
	}
	if result != (AlterResult{Was: 1, RF: 2, Changed: true}) {
		t.Fatalf("result = %+v", result)
	}
	if fixed.proposals != 1 {
		t.Fatalf("proposed %d times, want once", fixed.proposals)
	}
	body := bsoncore.Document(fixed.bodies[0])
	if id, _ := body.Lookup("id").Int64OK(); id != int64(reconDB) {
		t.Errorf("body id = %d", id)
	}
	if rf, _ := body.Lookup("rf").Int32OK(); rf != 2 {
		t.Errorf("body rf = %d", rf)
	}
}

func TestAlterDatabaseRFRefusesAnUnknownDatabase(t *testing.T) {
	_, fixed, err := alterOn(t, alterFixture(t, 1), "nope", 2)
	wantRefusal(t, err, cluster.CodeNotFound)
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFRefusesAboveTheDataMembers: a factor above the active data members.
// [BREAK: delete the data-member half of the RF check]
func TestAlterDatabaseRFRefusesAboveTheDataMembers(t *testing.T) {
	// n3 becomes a witness: three voters remain, and two data members.
	witness := alterFixture(t, 1)
	for i := range witness.Members {
		if witness.Members[i].ID == "n3" {
			witness.Members[i].Witness = true
		}
	}
	_, fixed, err := alterOn(t, witness, alterDB, 3)
	wantRefusal(t, err, cluster.CodeRFUnsupported, "needs at least 3 active data members", "has 2", "hoarddb dump", "create database app { replication_factor: 3 }", "hoarddb restore")
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFRefusesAboveOneBelowThreeVoters: a factor above 1 needs three voters.
// [BREAK: delete the voter half of the RF check]
func TestAlterDatabaseRFRefusesAboveOneBelowThreeVoters(t *testing.T) {
	st := alterFixture(t, 1)
	st.Voters = st.Voters[:2]
	_, fixed, err := alterOn(t, st, alterDB, 2)
	wantRefusal(t, err, cluster.CodeRFUnsupported, "needs at least 3 voters", "has 2")
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFRefusesWhileAMemberIsDown covers down, joining and leaving.
// [BREAK: refuse only a down member]
func TestAlterDatabaseRFRefusesWhileAMemberIsDown(t *testing.T) {
	for _, word := range []string{"down", "joining", "leaving"} {
		t.Run(word, func(t *testing.T) {
			st := alterFixture(t, 1)
			// n3 is the member in the state under test; D stays at 2 or more for rf 2.
			for i := range st.Members {
				if st.Members[i].ID == "n3" {
					st.Members[i].State = map[string]cluster.MemberState{"down": cluster.MemberDown, "joining": cluster.MemberJoining, "leaving": cluster.MemberLeaving}[word]
				}
			}
			if word == "joining" {
				// A joiner blocks the raise only when it holds pairs of a database at replication factor 2 or more.
				st.Databases = append(st.Databases, cluster.Database{Name: "other", ID: 2, RF: 2, SchemaVersion: 1})
				st.SeedBitmaps = append(st.SeedBitmaps, cluster.SeedBitmap{Node: "n3", DBID: 2, Bits: bytes.Repeat([]byte{0xFF}, 1024)})
			}
			_, fixed, err := alterOn(t, st, alterDB, 2)
			wantRefusal(t, err, cluster.CodeUnavailable, "n3", word, "raise again once every member is active")
			if fixed.proposals != 0 {
				t.Fatalf("proposed %d times", fixed.proposals)
			}
		})
	}
}

// TestAlterDatabaseRFRefusesWhileCopiesLackTheirBit: a copy of the committed factor with no
// SEEDED bit is a copy still being made.
// [BREAK: delete the copying check]
func TestAlterDatabaseRFRefusesWhileCopiesLackTheirBit(t *testing.T) {
	// n2 reports all but its first 512 slots.
	st := alterFixtureBits(t, 2, func(member string) []byte {
		bits := bytes.Repeat([]byte{0xFF}, 1024)
		if member == "n2" {
			clear(bits[:64])
		}
		return bits
	})
	_, fixed, err := alterOn(t, st, alterDB, 3)
	wantRefusal(t, err, cluster.CodeUnavailable, "still copying to its replication factor 2", "slot copies are not ready yet", "describe database app")
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFRefusesALowering: this build only raises.
// [BREAK: let a lower factor through]
func TestAlterDatabaseRFRefusesALowering(t *testing.T) {
	_, fixed, err := alterOn(t, alterFixture(t, 3), alterDB, 2)
	wantRefusal(t, err, cluster.CodeInvalidArgument, `has replication factor 3`, "lowering it is not available yet")
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFToTheSameFactorCommitsNothing: a retried raise whose first attempt
// committed lands here.
// [BREAK: propose anyway]
func TestAlterDatabaseRFToTheSameFactorCommitsNothing(t *testing.T) {
	result, fixed, err := alterOn(t, alterFixture(t, 2), alterDB, 2)
	if err != nil {
		t.Fatalf("a repeat was refused: %v", err)
	}
	if result != (AlterResult{Was: 2, RF: 2, Changed: false}) {
		t.Fatalf("result = %+v", result)
	}
	if fixed.proposals != 0 {
		t.Fatalf("proposed %d times", fixed.proposals)
	}
}

// TestAlterDatabaseRFReturnsWhatTheStateMachineRefusesAtApply: the state moved between the read
// and the commit (a member went down), so the pre-check passed and the state machine's own check
// at apply time refuses. The caller gets that refusal, nothing is reported changed. The real
// cluster proof is in cluster/harness. [BREAK: return nil when the proposal is refused]
func TestAlterDatabaseRFReturnsWhatTheStateMachineRefusesAtApply(t *testing.T) {
	before := alterFixture(t, 1)
	after := alterFixture(t, 1)
	setState(t, &after, "n3", "down")
	proposed := 0
	seams := alterSeams{
		state: func() cluster.ClusterState { return before },
		propose: func(context.Context, []byte) error {
			proposed++
			return cluster.CheckAlterRF(after, after.Databases[0], 2)
		},
	}
	result, err := alterDatabaseRF(context.Background(), seams, alterDB, 2)
	wantRefusal(t, err, cluster.CodeUnavailable, "n3 is down")
	if proposed != 1 || result.Changed {
		t.Fatalf("proposed %d times, result %+v: want one proposal and no change reported", proposed, result)
	}
}

// TestCopiesReadyCountsTheCommittedBits: the progress count and check 7 are one function.
// [BREAK: count the copy set at RF 1]
func TestCopiesReadyCountsTheCommittedBits(t *testing.T) {
	st := alterFixture(t, 2)
	ready, total := copiesReady(st, st.Databases[0])
	if total != 2*storage.SlotCount || ready != total {
		t.Fatalf("ready %d of %d, want every copy of every slot", ready, total)
	}
	st = alterFixtureBits(t, 2, func(member string) []byte {
		bits := bytes.Repeat([]byte{0xFF}, 1024)
		if member == "n2" {
			bits[0] = 0 // 8 slots, one member
		}
		return bits
	})
	table := cluster.BuildTable(st)
	want := 0
	for slot := range 8 {
		for _, member := range table.Copies(uint16(slot), 2) {
			if member.ID == "n2" {
				want++
			}
		}
	}
	ready, total = copiesReady(st, st.Databases[0])
	if total-ready != want || want == 0 {
		t.Fatalf("%d copies not ready, want %d", total-ready, want)
	}
}
