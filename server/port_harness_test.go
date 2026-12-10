package server

import (
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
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

// testNodePorts holds a node's reserved-and-still-bound listeners. The ports
// stay bound from reservation until the server closes them, so no outbound
// connection can claim one in the gap the old reserve-then-close helper left.
type testNodePorts struct {
	// ringAddr is the node's ring/identity address. Its internode port is
	// ringAddr's port + 1, which is the port internode is bound to, so a peer
	// that derives the internode address still dials the held listener.
	ringAddr      string
	internodeAddr string
	driverAddr    string
	internode     net.Listener
	driver        net.Listener
}

// reserveNodePorts binds a node's internode and driver ports and returns them
// with the ring address. The caller hands the listeners to the server
// (Service.driverListener / Service.internodeListener) rather than passing a
// released port string.
func reserveNodePorts(t testing.TB) *testNodePorts {
	t.Helper()
	internode := listenLoopback(t, "internode")
	tcpAddr, ok := internode.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("internode listener address %T is not a TCP address", internode.Addr())
	}
	if tcpAddr.Port <= 1 {
		t.Fatalf("internode port %d cannot serve as ring port+1", tcpAddr.Port)
	}
	ports := &testNodePorts{
		ringAddr:      net.JoinHostPort("127.0.0.1", strconv.Itoa(tcpAddr.Port-1)),
		internodeAddr: internode.Addr().String(),
		internode:     internode,
		driver:        listenLoopback(t, "driver"),
	}
	ports.driverAddr = ports.driver.Addr().String()
	// The server owns these once handed over; a second Close at test end is a
	// harmless no-op and catches a reservation that never reached a server.
	t.Cleanup(func() {
		_ = ports.internode.Close()
		_ = ports.driver.Close()
	})
	return ports
}

// rebind returns fresh listeners on the same addresses after Stop closed the
// previous ones. A restarted node must come back on the same ports — a fresh
// :0 reservation would change its identity and its peers would keep dialing
// the old address — so the addresses are re-bound explicitly and retried
// briefly for a socket that has not finished closing.
func (p *testNodePorts) rebind(t testing.TB) *testNodePorts {
	t.Helper()
	fresh := &testNodePorts{
		ringAddr:      p.ringAddr,
		internodeAddr: p.internodeAddr,
		internode:     listenLoopbackAddr(t, "internode", p.internodeAddr),
		driverAddr:    p.driverAddr,
		driver:        listenLoopbackAddr(t, "driver", p.driverAddr),
	}
	t.Cleanup(func() {
		_ = fresh.internode.Close()
		_ = fresh.driver.Close()
	})
	return fresh
}

// listenLoopback binds an ephemeral loopback TCP port and returns the
// listener, which stays bound until the caller (or t.Cleanup) closes it.
func listenLoopback(t testing.TB, what string) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve %s port: %v", what, err)
	}
	return ln
}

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
// listener bound and hands it to the server, and a second net.Listen on either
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
	srv.internodeListener = ports.internode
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
// test (cluster-always-on spec 7.3, step A3): a test that builds a node from clusterTestConfig must
// be able to start it. The listeners its ports were reserved on have to reach the service, or Start
// finds its own reservation in the way and refuses to bind the configured address.
func TestClusterTestConfigStartsOnThePortsItReserved(t *testing.T) {
	cfg, ports := clusterTestConfig(t)
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.driverListener, qs.internodeListener = ports.driver, ports.internode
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
	if got := qs.internodeTCPLn.Addr().String(); got != ports.internodeAddr {
		t.Errorf("the internode listener is on %s, want the reserved %s", got, ports.internodeAddr)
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
		{what: "internode", addr: ports.internodeAddr},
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
