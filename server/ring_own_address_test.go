package server

import (
	"net"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
)

// TestADriverConnectedToASoleMemberFindsItAgainAfterItsAddressChanges (the driver case): a
// zero-config node holds a database for a connected driver and is stopped; the developer restarts
// it advertising another address, as the notice says to. Its row and its Raft seat name the new
// address, and a driver that connects again logs in and still sees the database, so the change
// loses nothing and needs no other setting on the node.
func TestADriverConnectedToASoleMemberFindsItAgainAfterItsAddressChanges(t *testing.T) {
	dir, peer := t.TempDir(), ringClusterPeerPort(t)
	qs, client := ringMemberWithRoot(t, dir, peer, true)
	if created := ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "kept"}); created.Cmd != wire.AdminCreateDatabase {
		t.Fatalf("create_database answered %q", created.Cmd)
	}
	before := qs.ringNode.State().Members[0]
	if err := qs.Stop(); err != nil {
		t.Fatalf("stopping the node under the connected driver: %v", err)
	}

	_, port, err := net.SplitHostPort(peer.addr)
	if err != nil {
		t.Fatal(err)
	}
	moved := net.JoinHostPort("127.0.0.2", port)
	restarted := newCapacityService(t, func(cfg *config.Config) {
		cfg.Storage.DataDir = dir
		cfg.Server.NodeID = "node-a"
		cfg.Server.Listen = peer.addr
		cfg.TCP.Listen = "127.0.0.1:0"
		cfg.Cluster.Enabled = true
		cfg.Cluster.Advertise = moved
	}, discardLogger())
	ringClusterStart(t, restarted)
	awaitClusterRoot(t, restarted, "root")

	row := restarted.ringNode.State().Members[0]
	if row.DataAddr != moved || before.DataAddr == moved {
		t.Fatalf("the row is at %s (it was %s), want %s", row.DataAddr, before.DataAddr, moved)
	}
	if seat, found, err := restarted.ringNode.SeatOf("node-a"); err != nil || !found || seat != moved {
		t.Fatalf("the Raft seat is %q (found %v, %v), want %s", seat, found, err, moved)
	}
	again := dialTCPServer(t, restarted.tcpListener.Addr().String())
	again.loginAs("root", rootTestPassword)
	names := u78Names(ringAdmin(t, again, wire.RingAdminRequest{Cmd: wire.AdminShowDatabases}))
	if !slices.Contains(names, "kept") {
		t.Fatalf("after the address change the driver sees databases %v, want kept among them", names)
	}
}
