package cluster

import (
	"testing"
)

// TestARemovedIdRegistersAgainAtANewAddressWithANewKey: [a removed id comes back only as a new
// registration: under a higher incarnation, at any address, with the key its new process made. The
// row becomes joining with that address and key, the ledger gains one admission, a replay of it
// believes the new key and not the old one, and the same incarnation is refused]. BREAK: let a
// removed row keep its old key or address when it registers again.
func TestARemovedIdRegistersAgainAtANewAddressWithANewKey(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "active"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "down"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "removed"))
	oldKey := trustPublic("n4")
	newKey := trustPublic("n4-on-a-new-machine")
	ledger := len(st.Ledger)

	sameLife := fsmRegisterBody("n4", 1, "n4-new:9", false)
	if _, err := st.ApplyCommand(Command{Version: CommandVersion, Kind: CommandRegisterMember, BaseSeq: uint64(st.StateSeq), Body: trustSigned(st, CommandRegisterMember, sameLife)}); err == nil {
		t.Fatal("a registration at the removed row's own incarnation was accepted")
	}

	body := fsmDoc(fsmStr("id", "n4"), fsmI64("incarnation", 2), fsmStr("data_addr", "n4-new:9"), fsmBool("witness", false),
		fsmBin("placing_set", fsmBitsAt(1, 2, 3)), fsmLevels(), fsmBin("public_key", newKey))
	fsmApply(t, &st, CommandRegisterMember, body)
	row, ok := fsmMember(st, "n4")
	if !ok || row.State != MemberJoining || row.DataAddr != "n4-new:9" || row.Incarnation != 2 || string(row.PublicKey) != string(newKey) {
		t.Fatalf("the row after the new registration is %+v (present %v), want joining at n4-new:9, incarnation 2, with the new key", row, ok)
	}
	if len(st.Ledger) != ledger+1 || st.Ledger[len(st.Ledger)-1].Kind != LedgerAdmit {
		t.Fatalf("the ledger went from %d to %d entries, want one admission more", ledger, len(st.Ledger))
	}
	table, err := ReplayLedger(st.TrustLedger(), anchorKeyID())
	if err != nil {
		t.Fatalf("the ledger does not replay: %v", err)
	}
	if got, known := table.Member("n4"); !known || KeyID(got.PublicKey) != KeyID(newKey) || KeyID(got.PublicKey) == KeyID(oldKey) {
		t.Fatalf("the replayed key of n4 is %v (known %v), want the new one", KeyID(got.PublicKey), known)
	}
}

// TestADialAddressIsNotGivenForARemovedMember: [the address peers dial is the committed one for a
// member in any state but removed; a removed row keeps its address as a tombstone, and handing it
// out would let a pending sender dial the member again]. BREAK: return the address of a removed row.
func TestADialAddressIsNotGivenForARemovedMember(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "active"))
	r := &Raft{fsm: &clusterFSM{state: st}}
	if addr, ok := r.DialAddr("n4"); !ok || addr != "n4:1" {
		t.Fatalf("DialAddr of an active member is %q, %v", addr, ok)
	}
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "down"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "removed"))
	r.fsm.state = st
	if addr, ok := r.DialAddr("n4"); ok {
		t.Fatalf("DialAddr of a removed member is %q, want none", addr)
	}
	if addr, ok := r.MemberAddr("n4"); !ok || addr != "n4:1" {
		t.Fatalf("MemberAddr must keep answering for the tombstone, got %q, %v", addr, ok)
	}
}

// TestNoCommittedKeyIsBelievedForARemovedMember: [MemberKey, and so KeyOf and KnownKey in committed
// mode, skip a removed row: the tombstone keeps the key for the ledger's replay, not for trust].
// BREAK: return the tombstone's key.
func TestNoCommittedKeyIsBelievedForARemovedMember(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandRegisterMember, fsmRegisterBody("n4", 1, "n4:1", false))
	if _, known := st.MemberKey("n4"); !known {
		t.Fatal("a registered member's key is not known")
	}
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "down"))
	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n4", "removed"))
	if _, known := st.MemberKey("n4"); known {
		t.Fatal("MemberKey still answers for a removed member")
	}
}
