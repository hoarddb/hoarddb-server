package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests start three real servers on loopback with a real ring and a
// real cluster token. Nothing is mocked, because the point of this work was to
// replace an implementation that reported replication success without sending
// anything: only an end-to-end test can show that data actually arrives.

const (
	testRootUser     = "admin"
	testRootPassword = "cluster-test-password"
	testDatabase     = "bench"
	testBucket       = "docs"
)

type testNode struct {
	cfg    *config.Config
	addr   string
	server *Service
	client *transport.DriverClient
}

type testCluster struct {
	t     testing.TB
	nodes []*testNode
	addrs []string
	// driverAddrs is each node's TCP driver (client-facing) listen address,
	// separate from addrs (the internode/ring address, also node identity):
	// with QUIC gone the driver listener is the only client transport, so
	// multi-node tests on one host need one unique driver port per node the
	// way they already needed one internode port per node.
	driverAddrs []string
	rf          int
	token       string
	// fingerprints is each node's canonical TLS fingerprint, generated before
	// any listener starts so every node can pin every other one.
	fingerprints []string
	// ports holds each node's still-bound listeners, handed to its server.
	ports []*testNodePorts
	// started records which nodes have already consumed their first listener
	// set, so a restart re-binds the same addresses instead of reusing the
	// listeners Stop closed.
	started []bool
	// configure, when set, adjusts a node's config after the harness builds it
	// and before the node starts: the one way a test gives two nodes of one
	// cluster different settings (a sealed node beside a plaintext one).
	configure func(index int, cfg *config.Config)
	// tune, when set, adjusts a node's cluster after it is built and before it
	// starts, at every start: the one race-free moment to change a field the
	// running node's goroutines read, such as the write-concern timeout.
	tune func(index int, c *Cluster)
}

// clusterTestLogger, when set, is the logger every node started afterwards
// is built with.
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

// ringNode is the ports' node identity: the ring address, which is what the
// membership set records and peers derive the internode address from.
func (p *testNodePorts) ringNode() ring.Node {
	return ring.Node{ID: p.ringAddr, Addr: p.ringAddr}
}

// fabricatedMemberAddr returns a distinct address for a member that is
// recorded or proposed but never started. It binds nothing and is never
// handed to a server, so a dial to it fails fast (connection refused) instead
// of stalling on a handshake to a listener no one serves. The range is below
// the ephemeral range, which the kernel does not hand to outbound
// connections; nothing binds these ports in the test binary.
var fabricatedPort int32 = 21000

func fabricatedMemberAddr(t *testing.T) string {
	t.Helper()
	port := atomic.AddInt32(&fabricatedPort, 1)
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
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

// preGeneratedNodeFingerprints creates each node's TLS key once, up front,
// and returns the canonical fingerprints. Generating before the cluster
// starts is what lets every node pin every other one instead of trusting an
// unverified first connection.
func preGeneratedNodeFingerprints(t testing.TB, dirs []string) []string {
	t.Helper()
	fingerprints := make([]string, len(dirs))
	for i, dir := range dirs {
		_, fingerprint, err := transport.LoadOrCreateKeys(filepath.Join(dir, "keys"))
		if err != nil {
			t.Fatalf("generate keys for %s: %v", dir, err)
		}
		fingerprints[i] = fingerprint
	}
	return fingerprints
}

// trustJoinerFingerprint seeds the newcomer's certificate into every cluster
// node's learned peer store, keyed by its internode address. A node added
// after the cluster started is not in anyone's configured seed_fingerprints;
// in production the operator configures the new node's fingerprint before
// adding it (or a future membership wire distributes it), while the tests
// pre-generate the key and seed the store directly. Without this the existing
// nodes refuse to dial the newcomer — the pin working as intended.
func trustJoinerFingerprint(t *testing.T, tc *testCluster, memberAddr, dir string) {
	t.Helper()
	paths, _, err := transport.LoadOrCreateKeys(filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatalf("load joiner keys: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(paths.Cert, paths.Key)
	if err != nil {
		t.Fatalf("load joiner certificate: %v", err)
	}
	pub, err := transport.ParseEd25519PublicKey(cert)
	if err != nil {
		t.Fatalf("parse joiner public key: %v", err)
	}
	internodeAddr, err := transport.InternodePeerAddr(memberAddr)
	if err != nil {
		t.Fatalf("derive internode address for %s: %v", memberAddr, err)
	}
	for _, n := range tc.nodes {
		// A stopped node trusts nothing new; it learns the joiner when it
		// returns, as it would in production.
		if n.server == nil || n.server.core.cluster == nil {
			continue
		}
		if err := n.server.core.cluster.knownServers.Trust(internodeAddr, pub); err != nil {
			t.Fatalf("trust joiner fingerprint on %s: %v", n.addr, err)
		}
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
	cfg.Server.Listen = ports.ringAddr
	cfg.Server.NodeID = ports.ringAddr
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
	t.Cleanup(func() { _ = srv.Stop() })
	assertPortsHeld(t, ports, "while the server runs")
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

// newTestCluster starts `count` nodes with replication factor rf on loopback.
func newTestCluster(t testing.TB, count, rf int) *testCluster {
	t.Helper()
	return newTestClusterWith(t, count, rf, nil)
}

// autoRebalanceOff is a config hook that keeps every node's background sweep
// off. It is set at construction because the sweep and the pending-copy worker
// read the flag from their first pass, so a write on a running node races.
func autoRebalanceOff(_ int, cfg *config.Config) {
	cfg.Server.AutoRebalance = false
}

// newTestClusterWith is newTestCluster with a per-node config hook; see
// testCluster.configure.
func newTestClusterWith(t testing.TB, count, rf int, configure func(index int, cfg *config.Config)) *testCluster {
	t.Helper()
	return newTestClusterTuned(t, count, rf, configure, nil)
}

// newTestClusterTuned is newTestClusterWith with a hook on each node's cluster;
// see testCluster.tune.
func newTestClusterTuned(t testing.TB, count, rf int, configure func(index int, cfg *config.Config), tune func(index int, c *Cluster)) *testCluster {
	t.Helper()
	tc := startTestClusterTuned(t, count, rf, configure, tune)
	tc.waitReady()
	return tc
}

// startTestClusterTuned starts the nodes of newTestClusterTuned and returns at
// once, before any node has gossiped: for a test about what happens before the
// cluster is ready. newTestClusterTuned is this plus waitReady.
func startTestClusterTuned(t testing.TB, count, rf int, configure func(index int, cfg *config.Config), tune func(index int, c *Cluster)) *testCluster {
	t.Helper()
	return startTestClusterOn(t, reserveClusterPorts(t, count), rf, configure, tune)
}

// reserveClusterPorts reserves the ports of count nodes.
func reserveClusterPorts(t testing.TB, count int) []*testNodePorts {
	t.Helper()
	ports := make([]*testNodePorts, count)
	for i := range ports {
		ports[i] = reserveNodePorts(t)
	}
	return ports
}

// startTestClusterOn is startTestClusterTuned on ports already reserved, one
// set per node: for a test that chooses its nodes' ring addresses.
func startTestClusterOn(t testing.TB, ports []*testNodePorts, rf int, configure func(index int, cfg *config.Config), tune func(index int, c *Cluster)) *testCluster {
	t.Helper()
	count := len(ports)

	base := t.TempDir()
	token, err := GenerateClusterToken()
	if err != nil {
		t.Fatalf("generate cluster token: %v", err)
	}

	tc := &testCluster{t: t, rf: rf, token: token, started: make([]bool, count), configure: configure, tune: tune}
	// A cluster left running keeps decoding BSON on its own goroutines for the
	// rest of the test binary's life, which races any later test that swaps
	// bson.DefaultRegistry. Callers may still stop it themselves.
	t.Cleanup(tc.stop)

	// Generate every node's TLS key before any listener starts: the
	// fingerprints are the trust anchor each node pins the others against, so
	// they must be known before the first node's config is built.
	dirs := make([]string, count)
	for i := range dirs {
		dirs[i] = filepath.Join(base, fmt.Sprintf("n%d", i+1))
		if err := os.MkdirAll(dirs[i], 0o755); err != nil {
			t.Fatalf("create node dir: %v", err)
		}
	}
	tc.fingerprints = preGeneratedNodeFingerprints(t, dirs)

	for _, nodePorts := range ports {
		tc.ports = append(tc.ports, nodePorts)
		tc.addrs = append(tc.addrs, nodePorts.ringAddr)
		tc.driverAddrs = append(tc.driverAddrs, nodePorts.driver.Addr().String())
	}

	for i := 0; i < count; i++ {
		tc.nodes = append(tc.nodes, tc.startNode(i, base, token))
	}
	return tc
}

// waitReady waits until the cluster is ready for a test's first request.
func (tc *testCluster) waitReady() {
	tc.t.Helper()
	count := len(tc.nodes)

	// Replication is not ready the instant a listener opens: peers gossip on a
	// background loop. Wait until every node knows every other node, and until
	// every node's member list is confirmed — for founders, once every founder
	// has answered and agreed (join-freeze spec §5.4, §16 F-A); until then a
	// node refuses every scoped request.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, n := range tc.nodes {
			if len(n.server.core.KnownNodes()) < count-1 || n.server.core.cluster.bootstrapped.Load() {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	tc.t.Fatalf("cluster did not converge: nodes did not all see each other and confirm their membership")
}

// startNode boots one node, its data directory and its client.
func (tc *testCluster) startNode(index int, base, token string) *testNode {
	tc.t.Helper()

	// A restart comes back on the same addresses: Stop closed the listeners
	// the server owned, so re-bind them rather than handing over closed ones
	//. Peers keep dialing the same internode address.
	ports := tc.ports[index]
	if tc.started[index] {
		ports = ports.rebind(tc.t)
		tc.ports[index] = ports
	}
	tc.started[index] = true

	dir := filepath.Join(base, fmt.Sprintf("n%d", index+1))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		tc.t.Fatalf("create node dir: %v", err)
	}
	if err := SaveClusterToken(dir, ClusterToken{
		Token:     token,
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		tc.t.Fatalf("save cluster token: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = dir
	cfg.Server.Listen = tc.addrs[index]
	// Node identity is its address, so every node derives the same ring from
	// the same member list.
	cfg.Server.NodeID = tc.addrs[index]
	cfg.Server.ReplicationFactor = tc.rf
	cfg.HashRing.SeedNodes = append([]string(nil), tc.addrs...)
	cfg.HashRing.SeedFingerprints = append([]string(nil), tc.fingerprints...)
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	cfg.Logging.Output = "stderr"
	// Multi-node tests put every node on one host; the TCP driver listener
	// defaults to a single address and would collide on the second node, so
	// each node gets its own reserved driver port.
	cfg.TCP.Listen = tc.driverAddrs[index]
	if tc.configure != nil {
		tc.configure(index, cfg)
	}

	srv, err := NewService(cfg, quietLogger())
	if err != nil {
		tc.t.Fatalf("new node %d: %v", index, err)
	}
	// Hand the server the listeners reserved above, so the ports stay bound
	// from reservation to serve instead of being released for the bind.
	srv.driverListener = ports.driver
	srv.internodeListener = ports.internode
	// A node reads a healthy disk unless its test says otherwise (BUG-0553):
	// every pull is guarded by the disk mark, so the host's real filesystem
	// must not decide whether a test about migration passes. A disk test pins
	// its own probe, which replaces this one.
	setCapacityProbes(tc.t, srv.core, harnessProbes)
	if tc.tune != nil {
		tc.tune(index, srv.core.cluster)
	}
	// Re-attach whatever is already on disk before replay runs, the same
	// order cmd/server/main.go uses (NewService, then LoadCatalog, then
	// Start, which replays the WAL): a restart with nothing loaded first
	// left the replay gate unable to tell a re-created database's
	// bucket from one replay is about to reconstruct itself, because
	// nothing had filtered the dropped generation's entries out of memory
	// yet (server/repl_recover.go:databaseDropAtOrBelowMark).
	if err := srv.LoadCatalog(); err != nil {
		tc.t.Fatalf("load catalog on node %d: %v", index, err)
	}
	// A node restarting on the same address is the normal case, but the
	// previous listener's socket can linger for a moment after Stop, so bind
	// with a short retry rather than failing a restart outright.
	if err := startWithRetry(srv, 3*time.Second); err != nil {
		tc.t.Fatalf("start node %d: %v", index, err)
	}
	if err := srv.core.SeedRootUser(testRootUser, testRootPassword); err != nil {
		// A restarted node finds the user already present; that is expected
		// and must not fail the boot.
		tc.t.Logf("seed root user on node %d: %v", index, err)
	}

	return &testNode{
		cfg:    cfg,
		addr:   tc.addrs[index],
		server: srv,
		client: tc.dial(index),
	}
}

// harnessProbes is greenProbes with an empty disk, so a harness node is below
// any mark a test sets, down to 1%: the test of the harness itself lowers the
// mark to prove the real disk is not read.
func harnessProbes(p *capacityProbes) {
	greenProbes(p)
	p.diskStatfs = fixedDisk(diskFixture(0))
}

// startWithRetry starts a node, retrying briefly if its address is still held
// by a listener that was just stopped.
func startWithRetry(srv *Service, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	var err error
	for {
		if err = srv.Start(); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// dial connects and authenticates a client against a node's driver listener.
func (tc *testCluster) dial(index int) *transport.DriverClient {
	tc.t.Helper()
	return tc.dialAddress(tc.driverAddrs[index])
}

// dialAddress connects and authenticates a client against an address, as an
// operator following one printed by the server would.
func (tc *testCluster) dialAddress(addr string) *transport.DriverClient {
	tc.t.Helper()

	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "server test driver client"}}, addr)
	if err != nil {
		tc.t.Fatalf("client TLS config for %s: %v", addr, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client, err := transport.NewDriverClient(ctx, addr, tlsCfg)
	if err != nil {
		tc.t.Fatalf("dial %s: %v", addr, err)
	}

	payload, err := bson.Marshal(AuthRequest{Username: testRootUser, Password: testRootPassword})
	if err != nil {
		tc.t.Fatalf("marshal auth: %v", err)
	}
	frame, err := client.SendRequest(ctx, transport.OpAuth, payload)
	if err != nil {
		tc.t.Fatalf("auth against %s: %v", addr, err)
	}
	if frame.Opcode != transport.OpAuthOK {
		tc.t.Fatalf("auth against %s rejected with %s", addr, frame.Opcode)
	}
	return client
}

// frame sends a request to a node and returns the response frame.
func (tc *testCluster) frame(index int, op transport.Opcode, req any) *transport.Frame {
	tc.t.Helper()

	if tc.nodes[index].client == nil {
		tc.t.Fatalf("node %d (%s) has no client: was it stopped?", index+1, tc.addrs[index])
	}
	payload, err := bson.Marshal(req)
	if err != nil {
		tc.t.Fatalf("marshal %s: %v", op, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	frame, err := tc.nodes[index].client.SendRequest(ctx, op, payload)
	if err != nil {
		tc.t.Fatalf("send %s to node %d: %v", op, index+1, err)
	}
	return frame
}

// ok sends a request and fails the test if the node answers with an error.
func (tc *testCluster) ok(index int, op transport.Opcode, req any) *transport.Frame {
	tc.t.Helper()
	frame := tc.frame(index, op, req)
	if frame.Opcode == transport.OpError {
		tc.t.Fatalf("node %d answered %s with an error: %s", index+1, op, string(frame.Payload))
	}
	return frame
}

func (tc *testCluster) stop() {
	for _, n := range tc.nodes {
		if n.server != nil {
			_ = n.server.Stop()
			n.server = nil
		}
		if n.client != nil {
			_ = n.client.Close()
			n.client = nil
		}
	}
}

// nodeIndexByAddr maps a ring identity (an address in these tests) to the
// node's index in the test cluster.
func nodeIndexByAddr(t testing.TB, addrs []string, id string) int {
	t.Helper()
	for i, addr := range addrs {
		if addr == id {
			return i
		}
	}
	t.Fatalf("no test node with identity %s", id)
	return -1
}

func mustNode(t *testing.T, c *Cluster, id string) ring.Node {
	t.Helper()
	for _, m := range c.Members() {
		if m.ID == id {
			return m
		}
	}
	t.Fatalf("node %s not found in cluster", id)
	return ring.Node{}
}

// bringMembershipTo makes every running node of tc adopt via's membership.
func (tc *testCluster) bringMembershipTo(t *testing.T, via *Cluster) {
	t.Helper()
	for index, node := range tc.nodes {
		if node.server == nil || node.server.core.cluster == via {
			continue
		}
		// What via's answer to the node's next gossip would carry: its view,
		// and the epochs the node missed (step 9.4).
		member := node.server.core.cluster
		answer := GossipResponse{Nodes: via.memberNodes(), Members: via.memberIDs(), Epoch: via.Epoch(), History: via.historyAbove(member.Epoch())}
		if err := member.reconcileAnswer(via.self.ID, answer); err != nil {
			t.Fatalf("bringing node %d's membership to %s's: %v", index+1, via.self.ID, err)
		}
	}
}
