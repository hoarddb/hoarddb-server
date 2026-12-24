package wire

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func dumpTestID() []byte {
	id := make([]byte, 16)
	for i := range id {
		id[i] = byte(i + 1)
	}
	return id
}

// TestDumpPinAdminCommandsCodecRoundTrip pins the three dump snapshot admin commands and their
// replies: canonical round-trip, the reply member snapshot_epoch (epoch is already a member of
// other admin replies), and the refusals of wrong members and lengths.
func TestDumpPinAdminCommandsCodecRoundTrip(t *testing.T) {
	for _, cmd := range []string{AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose} {
		if !slices.Contains(AdminCommands(), cmd) {
			t.Errorf("AdminCommands does not list %s", cmd)
		}
	}
	id := dumpTestID()
	requests := []RingAdminRequest{
		{Cmd: AdminDumpOpen},
		{Cmd: AdminDumpOpen, Databases: []string{"app"}},
		{Cmd: AdminDumpOpen, Databases: []string{"app", "other"}},
		{Cmd: AdminDumpKeepalive, Snapshot: id},
		{Cmd: AdminDumpClose, Snapshot: id},
	}
	for _, request := range requests {
		raw, err := EncodeRingAdmin(request)
		if err != nil {
			t.Fatalf("encoding %s (%v): %v", request.Cmd, request.Databases, err)
		}
		round, err := DecodeRingAdmin(raw)
		if err != nil {
			t.Fatalf("decoding %s: %v", request.Cmd, err)
		}
		if round.Cmd != request.Cmd || !slices.Equal(round.Databases, request.Databases) || !slices.Equal(round.Snapshot, request.Snapshot) {
			t.Errorf("%s round-trip = %+v, want %+v", request.Cmd, round, request)
		}
		if round.Databases != nil && request.Databases == nil {
			t.Errorf("%s answer sets Databases to empty non-nil when request carried none", request.Cmd)
		}
	}
	// Member order and names are canonical BSON: dump_open is cmd then databases; keepalive and
	// close are cmd then snapshot.
	raw, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDumpOpen, Databases: []string{"app"}})
	if err != nil {
		t.Fatal(err)
	}
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		t.Fatal(err)
	}
	keys := memberKeys(members)
	if len(keys) != 2 || keys[0] != "cmd" || keys[1] != "databases" {
		t.Errorf("dump_open request members are %v, want [cmd databases]", keys)
	}
	raw, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminDumpKeepalive, Snapshot: id})
	if err != nil {
		t.Fatal(err)
	}
	if members, err = bson.Raw(raw).Elements(); err != nil {
		t.Fatal(err)
	}
	if keys = memberKeys(members); len(keys) != 2 || keys[0] != "cmd" || keys[1] != "snapshot" {
		t.Errorf("dump_keepalive request members are %v, want [cmd snapshot]", keys)
	}

	// Refusals: an empty/duplicate/oversized database list, an open with a snapshot, a keepalive
	// that names databases, and a snapshot of the wrong length.
	bad := []RingAdminRequest{
		{Cmd: AdminDumpOpen, Databases: []string{}},
		{Cmd: AdminDumpOpen, Databases: []string{"app", "app"}},
		{Cmd: AdminDumpOpen, Databases: make([]string, 257)},
		{Cmd: AdminDumpOpen, Snapshot: id},
		{Cmd: AdminDumpKeepalive},
		{Cmd: AdminDumpClose},
		{Cmd: AdminDumpKeepalive, Snapshot: id[:15]},
		{Cmd: AdminDumpKeepalive, Snapshot: id, Databases: []string{"app"}},
		{Cmd: AdminDumpClose, Snapshot: id, Databases: []string{"app"}},
	}
	for i, request := range bad {
		if _, err := EncodeRingAdmin(request); err == nil {
			t.Errorf("bad request %d (%s) encoded; want a refusal", i, request.Cmd)
		}
	}

	replies := []RingAdminReply{
		{Cmd: AdminDumpOpen, Snapshot: id, SnapshotEpoch: 7, Nodes: 3, ExpiresMs: 1_800_000, IdleMs: 60_000},
		{Cmd: AdminDumpKeepalive, Nodes: 3, ExpiresMs: 1_700_000},
		{Cmd: AdminDumpClose, Nodes: 2},
	}
	for _, reply := range replies {
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatalf("encoding %s reply: %v", reply.Cmd, err)
		}
		round, err := DecodeRingAdminReply(raw)
		if err != nil {
			t.Fatalf("decoding %s reply: %v", reply.Cmd, err)
		}
		if round.Cmd != reply.Cmd || !slices.Equal(round.Snapshot, reply.Snapshot) || round.SnapshotEpoch != reply.SnapshotEpoch ||
			round.Nodes != reply.Nodes || round.ExpiresMs != reply.ExpiresMs || round.IdleMs != reply.IdleMs {
			t.Errorf("%s reply round-trip = %+v, want %+v", reply.Cmd, round, reply)
		}
	}
	raw, err = EncodeRingAdminReply(replies[0])
	if err != nil {
		t.Fatal(err)
	}
	if members, err = bson.Raw(raw).Elements(); err != nil {
		t.Fatal(err)
	}
	wantOpenKeys := []string{"cmd", "snapshot", "snapshot_epoch", "nodes", "expires_ms", "idle_ms"}
	if keys = memberKeys(members); !slices.Equal(keys, wantOpenKeys) {
		t.Errorf("dump_open reply members are %v, want %v", keys, wantOpenKeys)
	}
	badReplies := []RingAdminReply{
		{Cmd: AdminDumpOpen, Nodes: 3, ExpiresMs: 1, IdleMs: 1},
		{Cmd: AdminDumpOpen, Snapshot: id[:15], Nodes: 3, ExpiresMs: 1, IdleMs: 1},
		{Cmd: AdminDumpOpen, Snapshot: id, Nodes: 0, ExpiresMs: 1, IdleMs: 1},
		{Cmd: AdminDumpKeepalive, Nodes: 3, ExpiresMs: 1, IdleMs: 1},
		{Cmd: AdminDumpClose, Nodes: 2, ExpiresMs: 1},
		{Cmd: AdminDumpOpen, Snapshot: id, SnapshotEpoch: 1, Nodes: 1, ExpiresMs: 1, IdleMs: 1, Storage: "disk"},
		{Cmd: AdminDescribeNode, Snapshot: id, Node: &RingAdminNode{NodeID: "n1", Version: "devel", MemberState: "active", Members: 1, Voters: 1, Leader: "n1", DefaultRF: 1, Serving: ServingOK, StateRange: "1-1"}},
	}
	for i, reply := range badReplies {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("bad reply %d (%s) encoded; want a refusal", i, reply.Cmd)
		}
	}
	if got, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminDumpOpen, Databases: []string{"app", "other"}}); err != nil {
		t.Fatal(err)
	} else if _, err := DecodeRingAdmin(got); err != nil {
		t.Fatalf("decoded valid open: %v", err)
	}
	// The dump class is in RingClasses, never a transport opcode with an op rule.
	if !slices.Contains(RingClasses(), RingClassDumpSnapshot) {
		t.Error("RingClasses does not list RingClassDumpSnapshot")
	}
	if ringClassNames[RingClassDumpSnapshot] != "" {
		t.Errorf("RingClassName(RingClassDumpSnapshot) = %q, want empty: no admin class reaches admitIn", ringClassNames[RingClassDumpSnapshot])
	}
	if RingClassDumpSnapshot == 0 {
		t.Errorf("RingClassDumpSnapshot = 0x%02x, want a non-zero class byte", RingClassDumpSnapshot)
	}
}
