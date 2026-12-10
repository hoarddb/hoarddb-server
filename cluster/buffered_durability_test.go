package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// The refusal texts of buffered-durability spec 5.1, written out here so a rewording is a test
// change. Each names the database, says nothing was changed and gives the exact command that fixes it.
const (
	bufferedR1 = `Database "%s": durability: buffered keeps one copy in this release, and this create asks for replication_factor %d. Nothing was created. Run 'create database %s { replication_factor: 1, durability: buffered }', or leave out durability to keep every acknowledged write durable with %d copies.`
	bufferedR2 = `Database "%s": a memory database writes no log, so there is nothing to buffer and it is already lost on restart. Nothing was created. Leave out durability.`
	bufferedR3 = `Database "%s" is buffered (durability: buffered) and keeps one copy in this release, so its replication factor cannot be raised. Nothing was changed. Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: %d }'.`
	bufferedR4 = `Database "%s" keeps every acknowledged write durable, and making it buffered is not supported in this release. Nothing was changed. Create a new database with 'create database <name> { replication_factor: 1, durability: buffered }' and load it with the restore or ingest command's --buffered flag.`
	// R4b is a buffered row asked to become buffered.
	bufferedR4b = `Database "%s" is already buffered. Nothing was changed. Run 'describe database %s' to see its durability.`
	bufferedR5  = `Database "%s": this alter sets both replication_factor and durability, and one alter changes one of them. Nothing was changed. Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: <n> }'.`
	bufferedR6  = `alter_database: send rf, the replication factor to raise the database to (2 or more copies needs 3 voters), or durability: durable to make a buffered database durable.`
	bufferedR7  = `create_database: durability is "%s" and a durability is durable or buffered. Leave durability out for durable.`
)

func bufferedCreateBody(name string, id int64, rf int32, extra ...[]byte) []byte {
	elems := [][]byte{fsmStr("name", name), fsmI64("id", id), fsmI32("rf", rf), fsmI64("schema_version", 1)}
	return fsmDoc(append(elems, extra...)...)
}

// bufferedState is alterState with a buffered database "log" (id 2, one copy) beside "app" (id 1).
func bufferedState(t testing.TB) ClusterState {
	t.Helper()
	st := alterState(t, 1)
	fsmApply(t, &st, CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("durability", "buffered")))
	return st
}

// bufferedRefused applies kind with body at the state's current seq and demands the refusal text
// exactly, with the state byte for byte as it was.
func bufferedRefused(t *testing.T, st ClusterState, kind byte, body []byte, code Code, text string) {
	t.Helper()
	before := fsmEncoded(t, st)
	_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(st.StateSeq), Body: body})
	fsmWantCode(t, err, code)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Message != text {
		t.Fatalf("refusal reads\n  %v\nwant\n  %s", err, text)
	}
	if !bytes.Equal(before, fsmEncoded(t, st)) {
		t.Fatal("a refused command changed the state")
	}
}

// TestBufferedCreateAndRaiseRefusals is T7a: the refusals of spec 5.1 through the state machine, in
// their order, with the texts exact. Against: no refusal for a buffered create with rf 2, R1 after the
// RF_UNSUPPORTED rules, an alter that takes both or neither member, a raise of a buffered row.
func TestBufferedCreateAndRaiseRefusals(t *testing.T) {
	t.Run("R1 buffered with rf 2 is refused before the RF_UNSUPPORTED rules", func(t *testing.T) {
		// One voter and one data member: without R1 first this would be RF_UNSUPPORTED.
		st := ru3State(t, StateLevel)
		bufferedRefused(t, st, CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 2, fsmStr("durability", "buffered")),
			CodeInvalidArgument, fmt.Sprintf(bufferedR1, "log", 2, "log", 2))
	})
	t.Run("R2 buffered with memory storage", func(t *testing.T) {
		st := alterState(t, 1)
		bufferedRefused(t, st, CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("storage", "memory"), fsmStr("durability", "buffered")),
			CodeInvalidArgument, fmt.Sprintf(bufferedR2, "log"))
	})
	t.Run("R7 an unknown word", func(t *testing.T) {
		st := alterState(t, 1)
		bufferedRefused(t, st, CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("durability", "lazy")),
			CodeInvalidArgument, fmt.Sprintf(bufferedR7, "lazy"))
	})
	t.Run("a buffered create stores the row, and durable is the same as leaving it out", func(t *testing.T) {
		st := alterState(t, 1)
		fsmApply(t, &st, CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("durability", "buffered")))
		fsmApply(t, &st, CommandCreateDatabase, bufferedCreateBody("plain", st.NextDatabaseID, 1, fsmStr("durability", "durable")))
		byName := map[string]Database{}
		for _, row := range st.Databases {
			byName[row.Name] = row
		}
		if byName["log"].Durability != DurabilityBuffered {
			t.Errorf("log has durability %d, want buffered", byName["log"].Durability)
		}
		if byName["plain"].Durability != DurabilityDurable || byName["app"].Durability != DurabilityDurable {
			t.Errorf("plain %d and app %d, want both durable", byName["plain"].Durability, byName["app"].Durability)
		}
	})
	t.Run("R3 a raise of a buffered row, in CheckAlterRF and through the state machine", func(t *testing.T) {
		st := bufferedState(t)
		want := fmt.Sprintf(bufferedR3, "log", "log", "log", 2)
		err := CheckAlterRF(st, st.Databases[1], 2)
		if err == nil || err.Error() != want {
			t.Fatalf("CheckAlterRF reads %v, want %s", err, want)
		}
		bufferedRefused(t, st, CommandAlterDatabase, fsmDoc(fsmI64("id", 2), fsmI32("rf", 2)), CodeInvalidArgument, want)
	})
	t.Run("R4 buffered on a durable row, R4b buffered on a buffered row", func(t *testing.T) {
		st := bufferedState(t)
		bufferedRefused(t, st, CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmStr("durability", "buffered")), CodeInvalidArgument, fmt.Sprintf(bufferedR4, "app"))
		bufferedRefused(t, st, CommandAlterDatabase, fsmDoc(fsmI64("id", 2), fsmStr("durability", "buffered")), CodeInvalidArgument, fmt.Sprintf(bufferedR4b, "log", "log"))
	})
	t.Run("R5 both members, R6 neither", func(t *testing.T) {
		st := bufferedState(t)
		bufferedRefused(t, st, CommandAlterDatabase, fsmDoc(fsmI64("id", 2), fsmI32("rf", 2), fsmStr("durability", "durable")), CodeInvalidArgument, fmt.Sprintf(bufferedR5, "log", "log", "log"))
		bufferedRefused(t, st, CommandAlterDatabase, fsmDoc(fsmI64("id", 2)), CodeInvalidArgument, bufferedR6)
	})
	t.Run("durable on a buffered row makes it durable, on a durable row it is a no-op", func(t *testing.T) {
		st := bufferedState(t)
		fsmApply(t, &st, CommandAlterDatabase, fsmDoc(fsmI64("id", 2), fsmStr("durability", "durable")))
		if st.Databases[1].Durability != DurabilityDurable {
			t.Fatal("the alter left the row buffered")
		}
		fsmApply(t, &st, CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmStr("durability", "durable")))
		if st.Databases[0].Durability != DurabilityDurable || st.Databases[0].RF != 1 {
			t.Fatal("the no-op changed the row")
		}
	})
	t.Run("R9 below the level", func(t *testing.T) {
		st := ru3State(t, ru3Version)
		want := fmt.Sprintf("durability: buffered needs cluster version %d, and this cluster runs version %d", StateLevel, ru3Version)
		_, err := cvTry(&st, ru3Levels(), CommandCreateDatabase, bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("durability", "buffered")))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("a buffered create at version %d reads %v, want %q", ru3Version, err, want)
		}
	})
}

// TestTheBufferedRowSurvivesTheSnapshotAndTheLog is T16: a buffered row survives a snapshot encode
// and decode and a replay of the commands that made it, and a state with no buffered database
// carries no "durability" anywhere, so it is byte-identical to the level before except the level.
// Against: a decoder that drops the element, an encoder that writes it for every row.
func TestTheBufferedRowSurvivesTheSnapshotAndTheLog(t *testing.T) {
	commands := []struct {
		kind byte
		body func(st ClusterState) []byte
	}{
		{CommandCreateDatabase, func(st ClusterState) []byte {
			return bufferedCreateBody("log", st.NextDatabaseID, 1, fsmStr("durability", "buffered"))
		}},
		{CommandCreateDatabase, func(st ClusterState) []byte { return bufferedCreateBody("plain", st.NextDatabaseID, 1) }},
	}
	build := func() ClusterState {
		st := ru3State(t, StateLevel)
		for _, c := range commands {
			cvApply(t, &st, ru3Levels(), c.kind, c.body(st))
		}
		return st
	}
	live, replayed := build(), build()
	raw := fsmEncoded(t, live)
	if !bytes.Equal(raw, fsmEncoded(t, replayed)) {
		t.Fatal("replaying the commands made another state")
	}
	restored, err := DecodeClusterState(raw)
	if err != nil {
		t.Fatalf("the snapshot does not decode: %v", err)
	}
	for _, st := range []ClusterState{live, restored} {
		got := map[string]byte{}
		for _, row := range st.Databases {
			got[row.Name] = row.Durability
		}
		if got["log"] != DurabilityBuffered || got["plain"] != DurabilityDurable {
			t.Fatalf("durabilities %v, want log buffered and plain durable", got)
		}
	}
	if !bytes.Equal(raw, fsmEncoded(t, restored)) {
		t.Fatal("a restored state encodes to other bytes")
	}
	// Only the buffered row carries the element: one occurrence of the name in the snapshot.
	if n := bytes.Count(raw, []byte("durability")); n != 1 {
		t.Fatalf("the snapshot names durability %d times, want once (the buffered row only)", n)
	}
	plain := ru3State(t, StateLevel)
	cvApply(t, &plain, ru3Levels(), CommandCreateDatabase, bufferedCreateBody("plain", plain.NextDatabaseID, 1))
	if bytes.Contains(fsmEncoded(t, plain), []byte("durability")) {
		t.Fatal("a state with no buffered database carries durability")
	}
}

// TestTheVocabularyGateRefusesBufferedBelowTheLevel is T16b: with the cluster at one version below
// the level, a create carrying durability: buffered, an alter naming durability and a snapshot row
// carrying it are each refused with RequireFeature's text; at the level they pass. Against: a row
// missing from the vocabulary table, an encoder that does not gate the snapshot path.
func TestTheVocabularyGateRefusesBufferedBelowTheLevel(t *testing.T) {
	below := ru3State(t, ru3Version)
	needs := func(feature string) string {
		return fmt.Sprintf("%s needs cluster version %d, and this cluster runs version %d", feature, StateLevel, ru3Version)
	}
	create := bufferedCreateBody("log", below.NextDatabaseID, 1, fsmStr("durability", "buffered"))
	if _, err := cvTry(&below, ru3Levels(), CommandCreateDatabase, create); err == nil || !strings.Contains(err.Error(), needs("durability: buffered")) {
		t.Errorf("create below the level reads %v", err)
	}
	alter := fsmDoc(fsmI64("id", 1), fsmStr("durability", "durable"))
	if _, err := cvTry(&below, ru3Levels(), CommandAlterDatabase, alter); err == nil || !strings.Contains(err.Error(), needs("alter database durability")) {
		t.Errorf("alter below the level reads %v", err)
	}
	// A snapshot row: bytes a build wrote with no gate, decoded as a cluster below the level.
	row := ru3State(t, ru3Version)
	row.Databases = []Database{{Name: "log", ID: 1, RF: 1, SchemaVersion: 1, Durability: DurabilityBuffered}}
	row.NextDatabaseID = 2
	if _, err := EncodeClusterState(row); err == nil || !strings.Contains(err.Error(), needs("durability: buffered")) {
		t.Errorf("encoding a buffered row below the level reads %v", err)
	}
	if _, err := DecodeClusterState(encodeClusterStateInGivenOrder(row)); err == nil || !strings.Contains(err.Error(), needs("durability: buffered")) {
		t.Errorf("decoding a buffered row below the level reads %v", err)
	}

	at := ru3State(t, StateLevel)
	cvApply(t, &at, ru3Levels(), CommandCreateDatabase, bufferedCreateBody("log", at.NextDatabaseID, 1, fsmStr("durability", "buffered")))
	cvApply(t, &at, ru3Levels(), CommandAlterDatabase, fsmDoc(fsmI64("id", 1), fsmStr("durability", "durable")))
	if _, err := DecodeClusterState(fsmEncoded(t, at)); err != nil {
		t.Errorf("a state at the level does not round-trip: %v", err)
	}
}
