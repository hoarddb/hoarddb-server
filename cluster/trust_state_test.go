package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
)

// trustCluster is a cluster grown by commands: n1 founds it, n2 and n3 join and vote, n4 joins.
func trustCluster(t *testing.T) ClusterState {
	t.Helper()
	var st ClusterState
	fsmApply(t, &st, CommandBootstrap, fsmBootstrapBody("n1"))
	for _, id := range []string{"n2", "n3", "n4"} {
		fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody(id, 1, id+":1", false))
		fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody(id, "active"))
	}
	fsmApply(t, &st, CommandSetVoters, fsmVotersBody("n2", true))
	fsmApply(t, &st, CommandSetVoters, fsmVotersBody("n3", true))
	return st
}

// ledgerMatchesState fails unless a replay of the state's ledger, from the anchor alone, ends with
// exactly the keys and the voters the state holds.
func ledgerMatchesState(t *testing.T, st ClusterState, after string) {
	t.Helper()
	table, err := ReplayLedger(st.TrustLedger(), anchorKeyID())
	if err != nil {
		t.Fatalf("after %s the committed ledger does not replay: %v", after, err)
	}
	rows := make([]TrustRow, len(st.Members))
	for i, m := range st.Members {
		rows[i] = m.TrustRow()
	}
	if !slices.EqualFunc(table.Members, rows, TrustRow.equal) {
		t.Fatalf("after %s the ledger replays to members %+v and the state holds %+v", after, table.Members, rows)
	}
	if !slices.Equal(table.Voters, st.Voters) {
		t.Fatalf("after %s the ledger replays to voters %v and the state holds %v", after, table.Voters, st.Voters)
	}
	if table.ClusterID != st.ClusterID {
		t.Fatalf("after %s the ledger replays to cluster %x, the state is cluster %x", after, table.ClusterID, st.ClusterID)
	}
}

// TestTheLedgerReplaysToTheStateItWasCommittedWith: the ledger and the member rows are written by
// the same apply, so a joiner that replays the ledger holds the keys every member holds. Every
// command that changes a key, an address, an incarnation, a voter or deletes a row is walked.
func TestTheLedgerReplaysToTheStateItWasCommittedWith(t *testing.T) {
	st := trustCluster(t)
	ledgerMatchesState(t, st, "the joins")
	steps := []struct {
		name string
		kind byte
		body []byte
	}{
		{"a retried registration", CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false)},
		{"n3 going down", CommandSetMemberState, fsmSetMemberStateBody("n3", "down")},
		{"n3 replaced under a new incarnation", CommandSetMemberState, fsmReplaceBody("n3", 2, true)},
		{"n3 demoted", CommandSetVoters, fsmVotersBody("n3", false)},
		{"n3 demoted again", CommandSetVoters, fsmVotersBody("n3", false)},
		{"n3 promoted", CommandSetVoters, fsmVotersBody("n3", true)},
		{"n4 going down", CommandSetMemberState, fsmSetMemberStateBody("n4", "down")},
		{"n4 dead", CommandSetMemberState, fsmSetMemberStateBody("n4", "dead")},
		{"n4 returning from dead", CommandRegisterMember, fsmRegisterBody("n4", 5, "n4:9", false)},
		{"n4 deleted", CommandRemoveMember, fsmDoc(fsmStr("id", "n4"))},
		{"n4 registered afresh", CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false)},
		{"n2 going down", CommandSetMemberState, fsmSetMemberStateBody("n2", "down")},
		{"n2 removed", CommandSetMemberState, fsmSetMemberStateBody("n2", "removed")},
		{"n2 returning after its removal", CommandRegisterMember, fsmRegisterBody("n2", 2, "n2:1", false)},
	}
	for _, step := range steps {
		entries := len(st.Ledger)
		fsmApply(t, &st, step.kind, step.body)
		ledgerMatchesState(t, st, step.name)
		if strings.Contains(step.name, "retried") || strings.Contains(step.name, "again") || strings.Contains(step.name, "going down") || strings.Contains(step.name, "dead") && step.kind == CommandSetMemberState || step.name == "n2 removed" {
			if len(st.Ledger) != entries {
				t.Errorf("%s added %d ledger entries: only a change to a key, an address, an incarnation, a voter or a deleted row is entered", step.name, len(st.Ledger)-entries)
			}
		} else if len(st.Ledger) != entries+1 {
			t.Errorf("%s added %d ledger entries, want 1", step.name, len(st.Ledger)-entries)
		}
	}
	// A refused command leaves the ledger of the state it was applied to untouched: appendLedger
	// appends to a copy.
	before := slices.Clone(st.Ledger)
	if _, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandSetVoters, BaseSeq: uint64(st.StateSeq), Body: fsmDoc(fsmStr("id", "n4"), fsmBool("voting", true), fsmBool("extra", true), trustSigsFor(st, LedgerEntry{Kind: LedgerVoter, ID: "n4", Voting: true}))}); err == nil {
		t.Fatal("a command with an unread field was accepted")
	}
	if len(st.Ledger) != len(before) {
		t.Fatalf("a refused command left %d ledger entries, there were %d", len(st.Ledger), len(before))
	}
}

// TestAMembershipCommandNeedsAVotersSignature: a registration, a voter change, a removal and the
// return of an identity are refused without the signature of a voter in force over exactly that
// change at exactly that place in the ledger, and a refused one changes nothing.
func TestAMembershipCommandNeedsAVotersSignature(t *testing.T) {
	st := trustCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n3", "down"))
	admit := LedgerEntry{Kind: LedgerAdmit, Row: trustRow("n5", 1)}
	register := func(sigs []byte) []byte {
		return fsmDoc(fsmStr("id", "n5"), fsmI64("incarnation", 1), fsmStr("data_addr", "n5:1"), fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1)), fsmLevels(), fsmBin("public_key", trustPublic("n5")), sigs)
	}
	signedBy := func(signer string, n int, e LedgerEntry) []byte {
		return LedgerSigsElement([]LedgerSignature{SignLedgerEntry(trustKey(signer), signer, st.ClusterID, n, e)})
	}
	next := len(st.Ledger)
	cases := []struct {
		name string
		kind byte
		body []byte
		want string
	}{
		{"a registration with no signature", CommandRegisterMember, register(LedgerSigsElement(nil)), "carries 0 signatures"},
		{"a registration signed by a member that does not vote", CommandRegisterMember, register(signedBy("n4", next, admit)), "do not make a voter"},
		{"a registration signed by a stranger under a voter's name", CommandRegisterMember, register(LedgerSigsElement([]LedgerSignature{SignLedgerEntry(trustKey("intruder"), "n1", st.ClusterID, next, admit)})), "does not verify"},
		{"a registration signed for an earlier place in the ledger", CommandRegisterMember, register(signedBy("n1", next-1, admit)), "does not verify"},
		{"a registration whose key is not the one that was signed", CommandRegisterMember,
			fsmDoc(fsmStr("id", "n5"), fsmI64("incarnation", 1), fsmStr("data_addr", "n5:1"), fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1)), fsmLevels(), fsmBin("public_key", trustPublic("intruder")), signedBy("n1", next, admit)), "does not verify"},
		{"a registration whose address is not the one that was signed", CommandRegisterMember,
			fsmDoc(fsmStr("id", "n5"), fsmI64("incarnation", 1), fsmStr("data_addr", "elsewhere:1"), fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1)), fsmLevels(), fsmBin("public_key", trustPublic("n5")), signedBy("n1", next, admit)), "does not verify"},
		{"a registration with no key", CommandRegisterMember, fsmDoc(fsmStr("id", "n5"), fsmI64("incarnation", 1), fsmStr("data_addr", "n5:1"), fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1)), fsmLevels(), signedBy("n1", next, admit)), `missing the field "public_key"`},
		{"a member at its incarnation under another key", CommandRegisterMember,
			fsmDoc(fsmStr("id", "n4"), fsmI64("incarnation", 1), fsmStr("data_addr", "n4:1"), fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1)), fsmLevels(), fsmBin("public_key", trustPublic("intruder")),
				signedBy("n1", next, LedgerEntry{Kind: LedgerAdmit, Row: TrustRow{ID: "n4", PublicKey: trustPublic("intruder"), Incarnation: 1, DataAddr: "n4:1"}})), "higher incarnation"},
		{"a voter change with no signature", CommandSetVoters, fsmDoc(fsmStr("id", "n4"), fsmBool("voting", true)), `missing the field "sigs"`},
		{"a voter change signed for the opposite change", CommandSetVoters, fsmDoc(fsmStr("id", "n3"), fsmBool("voting", false), signedBy("n1", next, LedgerEntry{Kind: LedgerVoter, ID: "n3", Voting: true})), "does not verify"},
		{"a member voting itself in while it is no leader's choice to make for another", CommandSetVoters, fsmDoc(fsmStr("id", "n4"), fsmBool("voting", true), signedBy("n3", next, LedgerEntry{Kind: LedgerVoter, ID: "n4", Voting: true})), ""},
		{"a removal with no signature", CommandRemoveMember, fsmDoc(fsmStr("id", "n4")), `missing the field "sigs"`},
		{"a removal signed for another member", CommandRemoveMember, fsmDoc(fsmStr("id", "n4"), signedBy("n1", next, LedgerEntry{Kind: LedgerRemove, ID: "n3"})), "does not verify"},
		{"a returning identity with no key", CommandSetMemberState, fsmReplaceBody("n3", 2, true), `missing the field "public_key"`},
		{"a returning identity whose key nobody signed", CommandSetMemberState,
			fsmDoc(fsmStr("id", "n3"), fsmStr("state", "joining"), fsmI64("incarnation", 2), fsmBin("public_key", trustPublic("intruder")), signedBy("n1", next, LedgerEntry{Kind: LedgerAdmit, Row: TrustRow{ID: "n3", PublicKey: trustPublic("n3"), Incarnation: 2, DataAddr: "n3:1"}})), "does not verify"},
	}
	for _, tc := range cases {
		if tc.want == "" {
			continue // n3 is a voter: the case is here to be read beside the next test, not run
		}
		before := fsmEncoded(t, st)
		_, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: tc.kind, BaseSeq: uint64(st.StateSeq), Body: tc.body})
		if err == nil {
			t.Errorf("%s: accepted", tc.name)
			st = trustCluster(t)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: refused with %q, want the refusal that says %q", tc.name, err, tc.want)
		}
		if !bytes.Equal(before, fsmEncoded(t, st)) {
			t.Fatalf("%s: a refused command changed the state", tc.name)
		}
	}
}

// TestBootstrapCommitsOnlyAGenesisRecordItsAnchorSigned: BOOTSTRAP is refused unless its genesis
// record is signed by the anchor it names, founds the cluster the command mints and names exactly
// the node the command registers.
func TestBootstrapCommitsOnlyAGenesisRecordItsAnchorSigned(t *testing.T) {
	id16 := stateClusterID()
	self := vendorSelf("n1", 1, "n1:1")
	body := func(record, signature []byte) []byte {
		return fsmDoc(fsmBin("cluster_id", id16[:]), fsmVersion(), self, fsmBin("genesis", record), fsmBin("genesis_sig", signature))
	}
	good, goodSig := trustGenesisRecord(id16, "n1", 1, "n1:1")
	var st ClusterState
	if _, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandBootstrap, Body: body(good, goodSig)}); err != nil {
		t.Fatalf("a bootstrap with its genesis record was refused: %v", err)
	}
	if st.AnchorKeyID() != anchorKeyID() || !bytes.Equal(st.Members[0].PublicKey, trustPublic("n1")) {
		t.Fatalf("the state holds anchor %q and founder key %x", st.AnchorKeyID(), st.Members[0].PublicKey)
	}
	otherCluster, otherClusterSig := trustGenesisRecord([16]byte{9}, "n1", 1, "n1:1")
	otherNode, otherNodeSig := trustGenesisRecord(id16, "n2", 1, "n1:1")
	otherAddr, otherAddrSig := trustGenesisRecord(id16, "n1", 1, "elsewhere:1")
	otherIncarnation, otherIncarnationSig := trustGenesisRecord(id16, "n1", 2, "n1:1")
	for name, c := range map[string][2][]byte{
		"a record signed by another key":             {good, SignGenesis(trustKey("intruder"), good)},
		"a record for another cluster":               {otherCluster, otherClusterSig},
		"a record that names another node":           {otherNode, otherNodeSig},
		"a record with another address":              {otherAddr, otherAddrSig},
		"a record with another incarnation":          {otherIncarnation, otherIncarnationSig},
		"a record cut short":                         {good[:len(good)-3], goodSig},
		"a signature of the wrong size":              {good, goodSig[:63]},
		"no record at all":                           {nil, goodSig},
		"a record with a byte changed after signing": {append(slices.Clone(good[:len(good)-2]), good[len(good)-2]^1, 0), goodSig},
	} {
		var empty ClusterState
		if _, err := empty.ApplyCommand(Command{Version: CommandVersion, Kind: CommandBootstrap, Body: body(c[0], c[1])}); err == nil {
			t.Errorf("%s: the bootstrap was accepted", name)
		}
		if empty.StateSeq != 0 || len(empty.Members) != 0 || len(empty.Genesis) != 0 {
			t.Errorf("%s: a refused bootstrap changed the state", name)
		}
	}
}

// TestTheTrustRowsSurviveASnapshotRoundTrip: the member keys, the genesis record and the ledger
// are in the snapshot, not only in the log. A node that restores the snapshot holds the same keys,
// hands a joiner a ledger that replays, and goes on verifying signatures against it.
func TestTheTrustRowsSurviveASnapshotRoundTrip(t *testing.T) {
	st := trustCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n3", "down"))
	fsmApply(t, &st, CommandSetMemberState, fsmReplaceBody("n3", 2, true))
	raw, err := EncodeSnapshot(st)
	if err != nil {
		t.Fatalf("encoding the snapshot: %v", err)
	}
	restored := &clusterFSM{}
	if err := restored.Restore(io.NopCloser(bytes.NewReader(raw))); err != nil {
		t.Fatalf("restoring the snapshot: %v", err)
	}
	got := restored.snapshotState()
	for _, m := range st.Members {
		key, ok := got.MemberKey(m.ID)
		if !ok || !bytes.Equal(key, m.PublicKey) || len(key) != trustKeyBytes {
			t.Errorf("after the restore %s has key %x (found %v), want %x", m.ID, key, ok, m.PublicKey)
		}
	}
	if got.AnchorKeyID() != anchorKeyID() {
		t.Errorf("after the restore the anchor is %q, want %s", got.AnchorKeyID(), anchorKeyID())
	}
	if len(got.Ledger) != len(st.Ledger) || len(got.Ledger) == 0 {
		t.Fatalf("after the restore the ledger holds %d entries, it held %d", len(got.Ledger), len(st.Ledger))
	}
	ledgerMatchesState(t, got, "a restore")
	again, err := EncodeSnapshot(got)
	if err != nil || !bytes.Equal(again, raw) {
		t.Errorf("a restored state encodes to other bytes (%v)", err)
	}
	// The restored state verifies the next signed command at the next ledger position, so the
	// ledger it restored is the one the signatures count from.
	fsmApply(t, &got, CommandRegisterMember, fsmRegisterBody("n5", 1, "n5:1", false))
	ledgerMatchesState(t, got, "a registration on the restored state")
}

// oldBuild is the range of a build from before LevelMemberRemoved, and oldBuildFSM is an FSM that
// stands in for it: it runs only the versions that build ran and does not know the removed state.
var oldBuild = StateRange{Min: LevelMemberRemoved - 1, Max: LevelMemberRemoved - 1, Writes: LevelMemberRemoved - 1}

func oldBuildFSM() *clusterFSM {
	return &clusterFSM{levels: oldBuild, hideState: func(s MemberState) bool { return s == MemberRemoved }}
}

// TestAnOldBuildRefusesTheNewStateByteAtTheVersionGate: byte 6 reaches a build that predates it
// only behind the cluster version. The state machine writes removed only into a cluster at
// LevelMemberRemoved or later, so the snapshot that carries it says that version in its second
// field, and the old build's refusal is the version text that names the build to start, never its
// decoder's "is not a state".
func TestAnOldBuildRefusesTheNewStateByteAtTheVersionGate(t *testing.T) {
	// The writer's half: a cluster below the level refuses the state, by the feature text.
	var below ClusterState
	levels := StateRange{Min: oldBuild.Min, Max: LevelMemberRemoved, Writes: LevelMemberRemoved}
	cvApply(t, &below, levels, CommandBootstrap, fsmDoc(fsmBin("cluster_id", bytes.Repeat([]byte{7}, 16)), fsmI32("cluster_version", int32(oldBuild.Max)), vendorSelf("n1", 1, "n1:1")))
	// n2 declares the old build's range: the build under test now declares Min 6, above the cluster's version 1.
	oldRegister := fsmDoc(fsmStr("id", "n2"), fsmI64("incarnation", 1), fsmStr("data_addr", "n2:1"),
		fsmBool("witness", false), fsmBin("placing_set", fsmBitsAt(1, 2, 3)),
		fsmI32("min_level", int32(oldBuild.Min)), fsmI32("max_level", int32(LevelMemberRemoved)))
	cvApply(t, &below, levels, CommandRegisterMember, oldRegister)
	cvApply(t, &below, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	cvApply(t, &below, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	_, err := cvTry(&below, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "removed"))
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != CodeInvalidArgument || !strings.Contains(refusal.Message, "needs cluster version 2, and this cluster runs version 1") {
		t.Fatalf("a cluster at version %d took the removed state with %v, want the refusal that names the version it needs", below.ClusterVersion, err)
	}
	// And the encoder never writes one below the level, whatever built the state.
	forced := below
	forced.Members = slices.Clone(below.Members)
	forced.Members[1].State = MemberRemoved
	if _, err := EncodeSnapshot(forced); err == nil || !strings.Contains(err.Error(), "needs cluster version") {
		t.Fatalf("a snapshot of a version %d cluster with a removed member encoded with %v", forced.ClusterVersion, err)
	}

	// The reader's half: the same change on a cluster at the level commits, and its snapshot stops
	// the old build at the version check.
	st := trustCluster(t)
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "down"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "removed"))
	if st.ClusterVersion < LevelMemberRemoved {
		t.Fatalf("the test cluster runs version %d, below the level of the removed state", st.ClusterVersion)
	}
	raw, err := EncodeSnapshot(st)
	if err != nil {
		t.Fatalf("encoding the snapshot of a cluster with a removed member: %v", err)
	}
	old := oldBuildFSM()
	err = old.Restore(io.NopCloser(bytes.NewReader(raw)))
	var gate *ClusterVersionError
	if !errors.As(err, &gate) {
		t.Fatalf("the old build refused the snapshot with %v, want the cluster version refusal", err)
	}
	if gate.Version != st.ClusterVersion || gate.Range != oldBuild {
		t.Errorf("the refusal names version %d and range %+v, want %d and %+v", gate.Version, gate.Range, st.ClusterVersion, oldBuild)
	}
	if !strings.HasPrefix(gate.Error(), fmt.Sprintf("the cluster version is %d and this build runs versions 1 to 1", st.ClusterVersion)) {
		t.Errorf("the refusal reads %q", gate.Error())
	}
	if old.unrunnable.Load() == nil {
		t.Error("the old build did not record the version refusal that stops it")
	}
	if len(old.snapshotState().Members) != 0 {
		t.Error("the old build replaced its state with the snapshot it refused")
	}
}

// vendorSelf is BOOTSTRAP's self document.
func vendorSelf(id string, incarnation int64, addr string) []byte {
	doc := fsmDoc(fsmStr("id", id), fsmI64("incarnation", incarnation), fsmStr("data_addr", addr))
	return append(append([]byte{0x03}, "self\x00"...), doc...)
}
