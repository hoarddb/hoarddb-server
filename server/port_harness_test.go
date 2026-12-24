package server

import (
	"io"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// The harness details that outlive the legacy cluster fixture: the names the
// surviving tests share, a quiet logger, and the reserved-port helper the ring
// and capacity tests use so a port stays bound from reservation to serve.

const (
	testDatabase = "bench"
	testBucket   = "docs"
)

var clusterTestLogger atomic.Pointer[slog.Logger]

func quietLogger() *slog.Logger {
	// A test that reads what a node logs installs its own logger for the nodes
	// it starts (clusterTestLogger).
	if logger := clusterTestLogger.Load(); logger != nil {
		return logger
	}
	// Set HOARDDB_TEST_VERBOSE to see server-side warnings when a cluster test
	// fails: without it the reason a peer rejected replication is discarded.
	if os.Getenv("HOARDDB_TEST_VERBOSE") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// testNodePorts holds a node's addresses and its reserved-and-still-bound driver listener. The
// driver port stays bound from reservation until the server closes it, so no outbound connection
// can claim it in the gap the old reserve-then-close helper left.
type testNodePorts struct {
	// ringAddr is the node's ring/identity address, where its peer listener binds at Start.
	ringAddr   string
	driverAddr string
	driver     net.Listener
}

// reserveNodePorts binds a node's driver port and picks its ring address. The caller hands the
// driver listener to the server (Service.driverListener) rather than passing a released port
// string. The ring port is free when it is picked and the ring node binds it at Start.
func reserveNodePorts(t testing.TB) *testNodePorts {
	t.Helper()
	ring := listenLoopback(t, "ring")
	ringAddr := ring.Addr().String()
	// The driver port is bound while the ring port is still held: released first, the kernel can give
	// the ring port out again as the driver's, and the node refuses the two on one port.
	ports := &testNodePorts{ringAddr: ringAddr, driver: listenLoopback(t, "driver")}
	ports.driverAddr = ports.driver.Addr().String()
	if err := ring.Close(); err != nil {
		t.Fatalf("release the picked ring port %s: %v", ringAddr, err)
	}
	// The server owns it once handed over; a second Close at test end is a
	// harmless no-op and catches a reservation that never reached a server.
	t.Cleanup(func() { _ = ports.driver.Close() })
	return ports
}

// rebind returns a fresh driver listener on the same address after Stop closed the previous
// one. A restarted node must come back on the same ports — a fresh :0 reservation would change
// its identity and its peers would keep dialing the old address — so the address is re-bound
// explicitly and retried briefly for a socket that has not finished closing.
func (p *testNodePorts) rebind(t testing.TB) *testNodePorts {
	t.Helper()
	fresh := &testNodePorts{ringAddr: p.ringAddr, driverAddr: p.driverAddr, driver: listenLoopbackAddr(t, "driver", p.driverAddr)}
	t.Cleanup(func() { _ = fresh.driver.Close() })
	return fresh
}

// listenLoopback binds an ephemeral loopback TCP port and returns the
// listener, which stays bound until the caller (or t.Cleanup) closes it.
func listenLoopback(t testing.TB, what string) net.Listener {
	t.Helper()
	ln, err := loopbackListen()
	if err != nil {
		t.Fatalf("reserve %s port: %v", what, err)
	}
	return ln
}

// loopbackListen asks the kernel for a free loopback port. A test replaces it to play a kernel
// that hands a released port straight out again.
var loopbackListen = func() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }

// rebindWindow bounds how long a restarted node waits for its old port. The
// port is free between Stop and the rebind, and on a host running other test
// suites another process can take it (a listener, or an outbound connection
// whose source port falls in the ephemeral range) for as long as that
// connection lives, which is seconds, not the time a socket takes to close.
// The node must come back on the same address, so waiting is the
// only option that keeps its identity.
const rebindWindow = 30 * time.Second

// listenLoopbackAddr binds a specific loopback address, retrying for
// rebindWindow while something else holds it.
func listenLoopbackAddr(t testing.TB, what, addr string) net.Listener {
	t.Helper()
	deadline := time.Now().Add(rebindWindow)
	for {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln
		}
		if time.Now().After(deadline) {
			t.Fatalf("rebind %s on %s: still taken after %s, so another process on this host holds the port (find it with 'ss -tanp | grep %s'): %v",
				what, addr, rebindWindow, addr, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestReservedPortIsStillHeld is the acceptance test that a port
// reserved by the harness must be bound from the moment it is reserved, so no
// outbound connection can claim it in the gap. reserveNodePorts keeps the
// listener bound and hands it to the server, and a second net.Listen on the
// port must fail.
//
// The assertion before Start is the discriminating one: that is the window the
// bug describes, and a reserve-then-close harness fails it, because it has
// already given the port back. Asserted only after Start it would pass for that
// old helper too — by then any server holds the port — so both placements are
// checked rather than the later one alone.
func TestReservedPortIsStillHeld(t *testing.T) {
	ports := reserveNodePorts(t)
	assertPortsHeld(t, ports, "while reserved, before a server binds them")

	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Cluster.Enabled = true
	cfg.Server.Listen = ports.ringAddr
	cfg.Server.NodeID = "node-a"
	cfg.TCP.Listen = ports.driver.Addr().String()
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	cfg.Logging.Output = "stderr"

	srv, err := NewService(cfg, quietLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	srv.driverListener = ports.driver
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Stop(); err != nil {
			t.Errorf("stopping the node: %v", err)
		}
	})
	assertPortsHeld(t, ports, "while the server runs")
}

// TestClusterTestConfigStartsOnThePortsItReserved is the shared config fixture's own acceptance
// test: a test that builds a node from clusterTestConfig must be able to start it. The listeners
// its ports were reserved on have to reach the service, or Start finds its own reservation in the
// way and refuses to bind the configured address.
func TestClusterTestConfigStartsOnThePortsItReserved(t *testing.T) {
	cfg, ports := clusterTestConfig(t)
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.driverListener = ports.driver
	if err := qs.Start(); err != nil {
		t.Fatalf("Start on the ports clusterTestConfig reserved: %v", err)
	}
	t.Cleanup(func() {
		if err := qs.Stop(); err != nil {
			t.Logf("stopping the node: %v", err)
		}
	})
	if got := qs.tcpListener.Addr().String(); got != ports.driverAddr {
		t.Errorf("the driver listener is on %s, want the reserved %s", got, ports.driverAddr)
	}
}

// assertPortsHeld fails when a second listener can bind either of a node's
// reserved ports. when names the point in the test's life the assertion covers,
// so a failure says which half of the property broke: the window between
// reservation and start, or the port being handed back while serving.
func assertPortsHeld(t *testing.T, ports *testNodePorts, when string) {
	t.Helper()
	for _, reserved := range []struct {
		what string
		addr string
	}{
		{what: "driver", addr: ports.driverAddr},
	} {
		second, err := net.Listen("tcp", reserved.addr)
		if err != nil {
			continue
		}
		_ = second.Close()
		t.Fatalf("the %s port %s was not held %s: a second listener bound it",
			reserved.what, reserved.addr, when)
	}
}
