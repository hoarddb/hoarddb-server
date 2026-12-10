package cluster

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// errCrashForTest is what a seam returns to end an update as a crash would.
var errCrashForTest = errors.New("crash injected between the seat and the row")

// reopenAt closes r and opens the same directory again advertising dataAddr and clientAddr, as a
// restart of a sole founder does.
func reopenAt(t *testing.T, r *Raft, dir, id, dataAddr, clientAddr string) *Raft {
	t.Helper()
	if err := r.Close(); err != nil {
		t.Fatalf("closing the first open: %v", err)
	}
	cfg := quickRaft(t, dir, id)
	cfg.DataAddr, cfg.ClientAddr = dataAddr, clientAddr
	return openOrFail(t, cfg)
}

func rowOf(t *testing.T, r *Raft, id string) Member {
	t.Helper()
	st := r.State()
	i, ok := st.memberIndex(id)
	if !ok {
		t.Fatalf("no member row for %s in %+v", id, st.Members)
	}
	return st.Members[i]
}

// TestRegisterMemberSameIncarnationChangesOnlyTheAddress (A1b-2, passes before the change: it pins
// the reuse the update relies on): an active member registered again at its incarnation and key
// with a new address changes its three fields and appends one ledger entry, and nothing else in the
// state moves, so the epoch, the slot ranking and the level are untouched.
func TestRegisterMemberSameIncarnationChangesOnlyTheAddress(t *testing.T) {
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	before := r.State()
	row := rowOf(t, r, "n1")
	moved := row
	moved.DataAddr, moved.ClientAddr = "n1:2", "n1:9"
	if _, err := r.proposeSigned(CommandRegisterMember, LedgerEntry{Kind: LedgerAdmit, Row: moved.TrustRow()}, func(sigs []LedgerSignature) []byte {
		return RegisterMemberBody(moved, make([]byte, seedBitmapBytes), r.Range(), sigs)
	}); err != nil {
		t.Fatalf("registering the sole member at a new address: %v", err)
	}
	after := r.State()
	if len(after.Ledger) != len(before.Ledger)+1 {
		t.Fatalf("ledger went from %d to %d entries, want one more", len(before.Ledger), len(after.Ledger))
	}
	want := before
	want.Members = append([]Member(nil), before.Members...)
	want.Members[0].DataAddr, want.Members[0].ClientAddr = "n1:2", "n1:9"
	want.Ledger, want.StateSeq = after.Ledger, after.StateSeq
	if !reflect.DeepEqual(want, after) {
		t.Fatalf("the update moved more than the address:\nwant %+v\n got %+v", want, after)
	}
	if after.Epoch != before.Epoch || after.Members[0].JoinedStateSeq != before.Members[0].JoinedStateSeq {
		t.Fatalf("epoch or joined_state_seq moved: %d -> %d, %d -> %d", before.Epoch, after.Epoch, before.Members[0].JoinedStateSeq, after.Members[0].JoinedStateSeq)
	}
}

// TestASoleMemberUpdatesItsRowAndSeat is the unit form of A1b-1: the committed row and the
// library's seat both name the new address after the update, with one ledger entry.
func TestASoleMemberUpdatesItsRowAndSeat(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	ledger := len(first.State().Ledger)
	r := reopenAt(t, first, dir, "n1", "n1:2", "n1:9")
	outcome, err := r.UpdateOwnAddress()
	if err != nil {
		t.Fatalf("UpdateOwnAddress: %v", err)
	}
	if !outcome.Updated || outcome.OldAddr != "n1:1" || outcome.NewAddr != "n1:2" {
		t.Fatalf("outcome %+v, want an update from n1:1 to n1:2", outcome)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:2" || row.ClientAddr != "n1:9" {
		t.Fatalf("row is %s / %s, want n1:2 / n1:9", row.DataAddr, row.ClientAddr)
	}
	if seat, found, err := r.SeatOf("n1"); err != nil || !found || seat != "n1:2" {
		t.Fatalf("seat is %q (found %v, %v), want n1:2", seat, found, err)
	}
	if got := len(r.State().Ledger); got != ledger+1 {
		t.Fatalf("ledger has %d entries, want %d", got, ledger+1)
	}
	again, err := r.UpdateOwnAddress()
	if err != nil || again.Updated || again.Warning != "" {
		t.Fatalf("a second call changed or warned: %+v, %v", again, err)
	}
}

// TestACrashBetweenTheSeatAndTheRowIsFinishedByTheNextStart (A1b-3, crash half): the seat moved
// and the node stopped before the row was proposed; the next start compares both again and
// finishes the job.
func TestACrashBetweenTheSeatAndTheRowIsFinishedByTheNextStart(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	r := reopenAt(t, first, dir, "n1", "n1:2", "")
	crashed := false
	HoldOwnAddressUpdateForTest(nil, func() error { crashed = true; return errCrashForTest })
	_, err := r.UpdateOwnAddress()
	HoldOwnAddressUpdateForTest(nil, nil)
	if !crashed || err == nil {
		t.Fatalf("the seam did not end the update (ran %v, err %v)", crashed, err)
	}
	if seat, _, _ := r.SeatOf("n1"); seat != "n1:2" {
		t.Fatalf("seat is %q after the crash, want it moved to n1:2", seat)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:1" {
		t.Fatalf("row is %s after the crash, want the old n1:1", row.DataAddr)
	}
	r = reopenAt(t, r, dir, "n1", "n1:2", "")
	if _, err := r.UpdateOwnAddress(); err != nil {
		t.Fatalf("finishing the update: %v", err)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:2" {
		t.Fatalf("row is %s after the next start, want n1:2", row.DataAddr)
	}
	if seat, _, _ := r.SeatOf("n1"); seat != "n1:2" {
		t.Fatalf("seat is %q after the next start, want n1:2", seat)
	}
}

// TestARefusedUpdateNeverRemovesTheSoleMemberFromItsConfiguration (A1b-3 refused half and A1b-7): a
// client address that is on another host than the new data address is refused before the library
// is touched: the seat and the row stay as they were, the configuration still names this node, and
// the one line names both values and the fix. RegisterJoiner would have removed the node's own id.
func TestARefusedUpdateNeverRemovesTheSoleMemberFromItsConfiguration(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	r := reopenAt(t, first, dir, "n1", "192.0.2.9:2", "192.0.2.8:9")
	outcome, err := r.UpdateOwnAddress()
	if err != nil {
		t.Fatalf("a refused update is a warning, not an error: %v", err)
	}
	if outcome.Updated || !strings.Contains(outcome.Warning, "192.0.2.9:2") || !strings.Contains(outcome.Warning, "192.0.2.8:9") || !strings.Contains(outcome.Warning, "n1:1") {
		t.Fatalf("outcome %+v, want a warning naming the old address, the new one and the client address", outcome)
	}
	if seat, found, _ := r.SeatOf("n1"); !found || seat != "n1:1" {
		t.Fatalf("seat is %q (found %v), want n1 still seated at n1:1", seat, found)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:1" {
		t.Fatalf("row is %s, want n1:1", row.DataAddr)
	}
}

// TestAJoinCommittedBetweenTheCheckAndTheProposalMakesTheUpdateWarnNotRewrite (A1b-8): a second row
// that commits after the sole test aborts the update with W1, leaves the row as it was and puts the
// seat back where the committed row says it is.
func TestAJoinCommittedBetweenTheCheckAndTheProposalMakesTheUpdateWarnNotRewrite(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	r := reopenAt(t, first, dir, "n1", "n1:2", "")
	HoldOwnAddressUpdateForTest(func(raft *Raft) {
		_, err := raft.RegisterJoiner(JoinRequest{
			Member:     Member{ID: "n2", PublicKey: trustPublic("n2"), Incarnation: 1, DataAddr: "n2:1"},
			PlacingSet: make([]byte, seedBitmapBytes),
		})
		if err != nil {
			t.Errorf("committing the second row: %v", err)
		}
	}, nil)
	defer HoldOwnAddressUpdateForTest(nil, nil)
	outcome, err := r.UpdateOwnAddress()
	if err != nil {
		t.Fatalf("UpdateOwnAddress: %v", err)
	}
	if outcome.Updated || !strings.Contains(outcome.Warning, "n1:1") || !strings.Contains(outcome.Warning, "n1:2") {
		t.Fatalf("outcome %+v, want W1 naming both addresses and no update", outcome)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:1" {
		t.Fatalf("row is %s, want it unchanged at n1:1", row.DataAddr)
	}
	if seat, _, _ := r.SeatOf("n1"); seat != "n1:1" {
		t.Fatalf("seat is %q, want it put back at the committed n1:1", seat)
	}
}

// TestAMemberWithPeersNeverRewritesItsOwnAddress (A1b-4, the sole test): another member that is not
// removed makes the node not sole, in either book; a removed row does not.
func TestAMemberWithPeersNeverRewritesItsOwnAddress(t *testing.T) {
	dir := t.TempDir()
	leader := openOrFail(t, quickRaft(t, dir, "n1"))
	joinSecond(t, leader)
	r := reopenAt(t, leader, dir, "n1", "n1:2", "")
	outcome, err := r.UpdateOwnAddress()
	if err != nil {
		t.Fatalf("UpdateOwnAddress: %v", err)
	}
	if outcome.Updated || !strings.Contains(outcome.Warning, "n1:1") || !strings.Contains(outcome.Warning, "n1:2") || !strings.Contains(outcome.Warning, "replace-node") {
		t.Fatalf("outcome %+v, want W1 naming both addresses and replace-node", outcome)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st := r.State(); len(st.Members) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if row := rowOf(t, r, "n1"); row.DataAddr != "n1:1" {
		t.Fatalf("row is %s, want n1:1 unchanged", row.DataAddr)
	}

	removed := ClusterState{Members: []Member{{ID: "n1", State: MemberActive}, {ID: "n2", State: MemberRemoved}}}
	if !soleMember(removed, []string{"n1"}, "n1") {
		t.Error("a removed row made the node not sole, want it ignored")
	}
	live := ClusterState{Members: []Member{{ID: "n1", State: MemberActive}, {ID: "n2", State: MemberJoining}}}
	if soleMember(live, []string{"n1"}, "n1") {
		t.Error("a joining row left the node sole")
	}
	if soleMember(removed, []string{"n1", "n3"}, "n1") {
		t.Error("a server in the library configuration with no row left the node sole")
	}
}

// TestAJoinerCanReplayTheLedgerOfASoleMemberThatChangedItsAddress: the same-incarnation arm appends
// a ledger admission when the address changes, and a joiner is pushed that ledger and replays it
// before it trusts anything (ReplayLedger). The replay must take the entry, with the same key and
// incarnation and the new address, or no node could ever join after the update.
// [BREAK: fold refuses an admission at the incarnation the table already holds].
func TestAJoinerCanReplayTheLedgerOfASoleMemberThatChangedItsAddress(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	r := reopenAt(t, first, dir, "n1", "n1:2", "")
	if outcome, err := r.UpdateOwnAddress(); err != nil || !outcome.Updated {
		t.Fatalf("UpdateOwnAddress: %+v, %v", outcome, err)
	}
	st := r.State()
	table, err := ReplayLedger(st.TrustLedger(), st.AnchorKeyID())
	if err != nil {
		t.Fatalf("a joiner cannot replay the ledger after the address change: %v", err)
	}
	if row, ok := table.Member("n1"); !ok || row.DataAddr != "n1:2" {
		t.Fatalf("the replayed row of n1 is %+v (found %v), want the new address n1:2", row, ok)
	}

	// A same-incarnation admission under another key is still refused: only the address may move.
	forged := st.TrustLedger()
	entries := append([]LedgerEntry(nil), forged.Entries...)
	entries[len(entries)-1].Row.PublicKey = trustPublic("intruder")
	forged.Entries = entries
	if _, err := ReplayLedger(forged, st.AnchorKeyID()); err == nil {
		t.Fatal("a ledger that re-admits n1 at the same incarnation under another key replayed")
	}
}

// TestALoneNodeStartedWithASeedListSaysItKeepsItsAddress (review F3): a node that was shrunk to one
// member and still opens in join mode (it has a seed list) does not wait on its own log, so it does
// not move its address; it says so, with both addresses and the fix, and changes nothing.
func TestALoneNodeStartedWithASeedListSaysItKeepsItsAddress(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := quickRaft(t, dir, "n1")
	cfg.Bootstrap = false
	cfg.DataAddr = "n1:2"
	r := openOrFail(t, cfg)
	outcome, err := r.UpdateOwnAddress()
	if err != nil {
		t.Fatalf("UpdateOwnAddress: %v", err)
	}
	for _, want := range []string{"n1:1", "n1:2", "HOARDDB_SEED_NODES"} {
		if !strings.Contains(outcome.Warning, want) {
			t.Errorf("the warning does not contain %q: %q", want, outcome.Warning)
		}
	}
	if outcome.Updated {
		t.Error("a node opened to join moved its address")
	}
	if seat, _, _ := r.SeatOf("n1"); seat != "n1:1" {
		t.Errorf("seat is %q, want it unchanged at n1:1", seat)
	}
	cfg = quickRaft(t, dir, "n1")
	cfg.Bootstrap = false
	_ = r.Close()
	same := openOrFail(t, cfg)
	if got, err := same.UpdateOwnAddress(); err != nil || got.Warning != "" {
		t.Errorf("a lone join-mode node at its committed address warned: %+v, %v", got, err)
	}
}
