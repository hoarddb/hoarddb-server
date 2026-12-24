package server

import (
	"net"
	"strconv"
	"testing"
	"time"
)

// TestAuditFix08BANodeBindsNoPortBesideItsDriverAndPeerPorts: ring traffic runs on the peer
// port, so a node binds nothing at its listen address plus one, where the earlier node-to-node
// listener sat.
func TestAuditFix08BANodeBindsNoPortBesideItsDriverAndPeerPorts(t *testing.T) {
	cfg, ports := clusterTestConfig(t)
	// The port beside the ring address is reserved, so the ring address's port plus one is known
	// to be free, then given back before the start: a listener there is one the node bound.
	beside := listenLoopback(t, "beside the ring port")
	besideAddr := beside.Addr().String()
	besidePort := beside.Addr().(*net.TCPAddr).Port
	cfg.Server.Listen = net.JoinHostPort("127.0.0.1", strconv.Itoa(besidePort-1))
	if err := beside.Close(); err != nil {
		t.Fatal(err)
	}
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.driverListener = ports.driver
	if err := qs.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := qs.Stop(); err != nil {
			t.Logf("stopping the node: %v", err)
		}
	})
	conn, err := net.DialTimeout("tcp", besideAddr, time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("a node bound %s, its listen address plus one; nodes talk on the peer port only", besideAddr)
	}
}
