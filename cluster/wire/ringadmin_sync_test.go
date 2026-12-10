package wire

import (
	"bytes"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAlterDatabaseDurabilityOnTheAdminWire is T7b: checkRingAdmin accepts durability on
// alter_database exclusive of rf, a request that names neither or both gets the text of R6 or R5, the
// reply of a durability alter carries durability and synced_nodes after copies_total, and an alter of
// the replication factor is the document every earlier build sent.
// Against: durability refused as a stray member, both members accepted, neither accepted, a reply that
// drops synced_nodes, and an rf alter that grows a member.
func TestAlterDatabaseDurabilityOnTheAdminWire(t *testing.T) {
	two := int32(2)
	asked, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminAlterDatabase, Database: "log", Durability: "durable"})
	if err != nil {
		t.Fatalf("an alter to durable is refused: %v", err)
	}
	if names := strings.Join(memberNames(t, asked), " "); names != "cmd database durability" {
		t.Fatalf("an alter to durable carries members %q, want \"cmd database durability\"", names)
	}
	decoded, err := DecodeRingAdmin(asked)
	if err != nil || decoded.Durability != "durable" || decoded.RF != nil {
		t.Fatalf("decoded request %+v, %v", decoded, err)
	}
	raise, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminAlterDatabase, Database: "log", RF: &two})
	if err != nil {
		t.Fatal(err)
	}
	if names := strings.Join(memberNames(t, raise), " "); names != "cmd database rf" {
		t.Fatalf("a raise carries members %q, want \"cmd database rf\"", names)
	}
	if back, err := DecodeRingAdmin(raise); err != nil || back.RF == nil || *back.RF != 2 || back.Durability != "" {
		t.Fatalf("decoded raise %+v, %v", back, err)
	}

	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminAlterDatabase, Database: "log", RF: &two, Durability: "durable"})
	if err == nil || !strings.Contains(err.Error(), cluster.AlterBothRefusal("log")) {
		t.Errorf("an alter that names rf and durability: err = %v, want R5", err)
	}
	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminAlterDatabase, Database: "log"})
	if err == nil || !strings.Contains(err.Error(), cluster.AlterNeitherRefusal) {
		t.Errorf("an alter that names neither: err = %v, want R6", err)
	}
	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminAlterDatabase, Database: "log", Durability: "lazy"})
	if err == nil || !strings.Contains(err.Error(), `"lazy"`) {
		t.Errorf("an alter to an unknown durability word: err = %v", err)
	}

	reply, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Durability: "durable", SyncedNodes: 3})
	if err != nil {
		t.Fatalf("the reply of an alter to durable is refused: %v", err)
	}
	names := memberNames(t, reply)
	if got := strings.Join(names, " "); got != "cmd database_id rf was_rf copies_ready copies_total durability synced_nodes" {
		t.Fatalf("the reply carries members %q", got)
	}
	back, err := DecodeRingAdminReply(reply)
	if err != nil || back.Durability != "durable" || back.SyncedNodes != 3 {
		t.Fatalf("reply round trip %+v, %v", back, err)
	}
	plain, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 2, WasRF: 1, CopiesReady: 1, CopiesTotal: 2})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(memberNames(t, plain), "durability") || slices.Contains(memberNames(t, plain), "synced_nodes") {
		t.Error("an rf alter reply carries durability or synced_nodes")
	}
	for _, bad := range []RingAdminReply{
		{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Durability: "durable"},
		{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, SyncedNodes: 2},
		{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Durability: "buffered", SyncedNodes: 2},
		{Cmd: AdminAlterDatabase, DatabaseID: 3, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Durability: "durable", SyncedNodes: -1},
		{Cmd: AdminDescribeDatabase, Name: "log", DatabaseID: 1, RF: 1, Buckets: []RingAdminListed{}, Storage: AdminStorageDisk, SyncedNodes: 1},
	} {
		if _, err := EncodeRingAdminReply(bad); err == nil {
			t.Errorf("the reply %+v was accepted", bad)
		}
	}
}

// TestSyncDatabaseIsCanonical is T19's request half: sync_database {database: "load"} is the 47 bytes
// of spec section 2, a request that names any other member is refused, and the reply is cmd,
// database_id and synced_nodes.
// Against: a different member order, an extra member accepted, a reply without the node count.
func TestSyncDatabaseIsCanonical(t *testing.T) {
	const want = "2f000000" + "02" + "636d6400" + "0e000000" + "73796e635f646174616261736500" + "02" + "646174616261736500" + "05000000" + "6c6f616400" + "00"
	raw, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminSyncDatabase, Database: "load"})
	if err != nil {
		t.Fatalf("a sync_database request is refused: %v", err)
	}
	if len(raw) != 47 || hex.EncodeToString(raw) != want {
		t.Fatalf("sync_database is %d bytes %x, want 47 bytes %s", len(raw), raw, want)
	}
	got, err := DecodeRingAdmin(raw)
	if err != nil || got.Cmd != AdminSyncDatabase || got.Database != "load" {
		t.Fatalf("decoded %+v, %v", got, err)
	}
	one := int32(1)
	for _, req := range []RingAdminRequest{
		{Cmd: AdminSyncDatabase},
		{Cmd: AdminSyncDatabase, Database: "load", RF: &one},
		{Cmd: AdminSyncDatabase, Database: "load", Durability: "durable"},
		{Cmd: AdminSyncDatabase, Database: "load", Name: "x"},
	} {
		if _, err := EncodeRingAdmin(req); err == nil {
			t.Errorf("the request %+v was accepted", req)
		}
	}
	if !slices.Contains(AdminCommands(), AdminSyncDatabase) {
		t.Error("AdminCommands does not list sync_database")
	}

	reply, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminSyncDatabase, DatabaseID: 7, SyncedNodes: 3})
	if err != nil {
		t.Fatalf("a sync_database reply is refused: %v", err)
	}
	if got := strings.Join(memberNames(t, reply), " "); got != "cmd database_id synced_nodes" {
		t.Fatalf("the reply carries members %q", got)
	}
	back, err := DecodeRingAdminReply(reply)
	if err != nil || back.DatabaseID != 7 || back.SyncedNodes != 3 {
		t.Fatalf("reply round trip %+v, %v", back, err)
	}
	for _, bad := range []RingAdminReply{
		{Cmd: AdminSyncDatabase, DatabaseID: 7},
		{Cmd: AdminSyncDatabase, SyncedNodes: 3},
		{Cmd: AdminSyncDatabase, DatabaseID: 7, SyncedNodes: 3, RF: 1},
		{Cmd: AdminSyncDatabase, DatabaseID: 7, SyncedNodes: 3, Durability: "durable"},
	} {
		if _, err := EncodeRingAdminReply(bad); err == nil {
			t.Errorf("the reply %+v was accepted", bad)
		}
	}
	if bytes.Contains(reply, []byte("rf")) {
		t.Error("the reply carries rf")
	}
}
