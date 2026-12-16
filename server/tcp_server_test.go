package server

import (
	"bufio"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// tcpServerClient is a minimal framed TLS client for driving the TCP
// listener in tests: dial, AUTH, then request/response calls.
type tcpServerClient struct {
	t    *testing.T
	conn *tls.Conn
	br   *bufio.Reader
}

func dialTCPServer(t *testing.T, addr string) *tcpServerClient {
	t.Helper()
	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "server test driver client"}}, addr)
	if err != nil {
		t.Fatalf("client TLS config: %v", err)
	}
	conn, err := tls.Dial("tcp", addr, tlsCfg)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &tcpServerClient{t: t, conn: conn, br: bufio.NewReader(conn)}
}

// call sends one frame and decodes the response, failing the test on any
// server OpError so a protocol problem is loud.
func (c *tcpServerClient) call(op transport.Opcode, req, resp interface{}) *transport.Frame {
	c.t.Helper()
	payload, err := bson.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal %s request: %v", op, err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	frame := transport.NewFrame(op, payload)
	if _, err := c.conn.Write(frame.Encode()); err != nil {
		c.t.Fatalf("write %s: %v", op, err)
	}
	f, err := transport.DecodeFrame(c.br)
	if err != nil {
		c.t.Fatalf("read response to %s: %v", op, err)
	}
	if f.Opcode == transport.OpError {
		var errResp ErrorResponse
		_ = bson.Unmarshal(f.Payload, &errResp)
		c.t.Fatalf("server error on %s: code=%d message=%q", op, errResp.Code, errResp.Message)
	}
	if resp != nil && len(f.Payload) > 0 {
		if err := bson.Unmarshal(f.Payload, resp); err != nil {
			c.t.Fatalf("unmarshal %s response: %v", op, err)
		}
	}
	return f
}

func (c *tcpServerClient) login() AuthResponse {
	c.t.Helper()
	return c.loginResponse("admin", testRootPassword)
}

// testRootPassword is the password newTCPEnabledServer gives the cluster's first administrator.
// It meets the default 12-character minimum, because a cluster member's root is created by the
// root task and measured there (server/ring_users_root.go:armClusterRoot).
const testRootPassword = "test-root-password"

// newTCPEnabledServer builds a one-node cluster (the only supported layout) with the TCP driver listener on a reserved loopback port, seeded
// with the cluster's first administrator through the root task, as cmd/server arms it. The
// reserved listeners are handed to the service before Start, so no other process can take a port
// in the gap; an edit that names an address of its own is bound from the configuration instead.
func newTCPEnabledServer(t *testing.T, mutate func(*config.Config)) (*Service, string) {
	t.Helper()
	return newTCPEnabledServerWithPorts(t, mutate, nil)
}

// newTCPEnabledServerWithPorts is newTCPEnabledServer with a hook that sees each port
// reservation before the service starts on it, so a test can occupy the derived ring address.
func newTCPEnabledServerWithPorts(t *testing.T, mutate func(*config.Config), reserved func(*testNodePorts)) (*Service, string) {
	t.Helper()
	var qs *Service
	// Each attempt takes a fresh data directory and reservation: the ring address is derived, not
	// held, so a retry on the same reservation would meet the same taken port.
	retryOnRingPortTaken(t, "Start", func() error {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		ports := enableClusterForTest(t, cfg)
		// The endpoint is on by default on one fixed loopback port, which every
		// start in this package would compete for; no test here scrapes it.
		cfg.Metrics.Enabled = false
		if mutate != nil {
			mutate(cfg)
		}
		if reserved != nil {
			reserved(ports)
		}
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		service, err := NewService(cfg, logger)
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if cfg.TCP.Listen == ports.driverAddr {
			service.driverListener = ports.driver
		}
		if cfg.Server.Listen == ports.ringAddr {
			service.internodeListener = ports.internode
		}
		if err := service.BootstrapUsers("admin", testRootPassword, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
			t.Fatalf("seeding the root user: %v", err)
		}
		if err := service.Start(); err != nil {
			if stopErr := service.Stop(); stopErr != nil {
				t.Logf("stopping the failed start: %v", stopErr)
			}
			return err
		}
		qs = service
		return nil
	})
	t.Cleanup(func() { _ = qs.Stop() })
	awaitClusterRoot(t, qs, "admin")
	addr := qs.tcpListener.Addr().String()
	if addr == "" {
		t.Fatal("TCP listener has no bound address after Start")
	}
	return qs, addr
}

// awaitClusterRoot waits until the root task of a cluster member has created name and this node
// installed it.
func awaitClusterRoot(t *testing.T, qs *Service, name string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, ok := qs.core.auth.UserInfo(name); ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the root task did not create %q within 30 s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestNewTCPEnabledServerBuildsAOneNodeCluster: the listener tests' shared fixture must build the
// only layout this release supports, so a call with no edit is still a one-member cluster whose root comes from the root task. Red while
// the fixture's cluster-off arm seeds users.json instead.
func TestNewTCPEnabledServerBuildsAOneNodeCluster(t *testing.T) {
	qs, _ := newTCPEnabledServer(t, nil)
	if !qs.config.Cluster.Enabled {
		t.Fatal("newTCPEnabledServer built a node with cluster mode off; every node is a cluster member")
	}
	state := qs.ringNode.State()
	if len(state.Members) != 1 || state.Members[0].ID != "node-a" {
		t.Fatalf("committed members %+v, want the single member node-a", state.Members)
	}
	if _, ok := qs.core.auth.UserInfo("admin"); !ok {
		t.Fatal("the fixture's root admin is not in the node's user table")
	}
}

// TestTCPServerMaxConnsNamedRefusal verifies HOARDDB_MAX_CONNS is real: a
// connection beyond the cap receives a named OpError (OVERLOADED) naming
// the cap, not an opaque close (spec 5.6).
func TestTCPServerMaxConnsNamedRefusal(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, func(cfg *config.Config) {
		cfg.Server.MaxConns = 2
	})
	_ = qs

	// Two connections fill the budget (the slots are held for the
	// connections' lifetimes — no AUTH needed, the cap is at accept-time).
	first := dialTCPServer(t, addr)
	defer func() { _ = first.conn.Close() }()
	second := dialTCPServer(t, addr)
	defer func() { _ = second.conn.Close() }()

	// The third is refused: the server still completes the TLS handshake,
	// then writes one OpError naming the cap, then closes.
	third := dialTCPServer(t, addr)
	_ = third.conn.SetDeadline(time.Now().Add(10 * time.Second))
	f, err := transport.DecodeFrame(third.br)
	if err != nil {
		t.Fatalf("read refusal: %v", err)
	}
	if f.Opcode != transport.OpError {
		t.Fatalf("refusal opcode = %s, want OpError", f.Opcode)
	}
	var errResp ErrorResponse
	if err := bson.Unmarshal(f.Payload, &errResp); err != nil {
		t.Fatalf("unmarshal refusal: %v", err)
	}
	if transport.ErrorCode(errResp.Code) != transport.ErrOverloaded {
		t.Fatalf("refusal code = %d, want OVERLOADED (%d)", errResp.Code, transport.ErrOverloaded)
	}
	if !strings.Contains(errResp.Message, "HOARDDB_MAX_CONNS") {
		t.Fatalf("refusal %q does not name the enforced cap", errResp.Message)
	}
	if !strings.Contains(errResp.Message, "retry shortly") {
		t.Fatalf("refusal %q lacks retry guidance", errResp.Message)
	}

	// A released slot admits a fresh connection again.
	_ = first.conn.Close()
	time.Sleep(100 * time.Millisecond)
	fresh := dialTCPServer(t, addr)
	_ = fresh.conn.SetDeadline(time.Now().Add(10 * time.Second))
	// The fresh connection is admitted; it must be able to AUTH, proving
	// the slot was freed and the refusal was not permanent.
	fresh.loginResponse("admin", testRootPassword)
}

// TestTCPServerNodeToNodeRefused guards spec 7 over the real server: a
// node-to-node opcode (REPL_PUSH) over TCP is refused by name.
func TestTCPServerNodeToNodeRefused(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	_ = c.conn.SetDeadline(time.Now().Add(10 * time.Second))

	frame := transport.NewFrame(transport.OpReplPush, []byte("{}"))
	if _, err := c.conn.Write(frame.Encode()); err != nil {
		t.Fatalf("write repl push: %v", err)
	}
	f, err := transport.DecodeFrame(c.br)
	if err != nil {
		t.Fatalf("read refusal: %v", err)
	}
	if f.Opcode != transport.OpError {
		t.Fatalf("refusal opcode = %s, want OpError", f.Opcode)
	}
	var errResp ErrorResponse
	_ = bson.Unmarshal(f.Payload, &errResp)
	if !strings.Contains(errResp.Message, "REPL_PUSH") {
		t.Fatalf("refusal %q does not name the refused opcode", errResp.Message)
	}
}

// TestTCPEnabledServerRetriesATakenRingPort (BUG-1158): the ring address is the internode port
// minus one, which the port reservation cannot hold, so another socket can take it between the
// reservation and Start. The fixture must come up anyway, on a fresh reservation.
// Break: drop the retry around Start in newTCPEnabledServerWithPorts.
func TestTCPEnabledServerRetriesATakenRingPort(t *testing.T) {
	occupied := 0
	qs, addr := newTCPEnabledServerWithPorts(t, nil, func(ports *testNodePorts) {
		if occupied > 0 {
			return
		}
		occupied++
		squatter, err := net.Listen("tcp", ports.ringAddr)
		if err != nil {
			t.Skipf("could not occupy the ring address %s to force the race: %v", ports.ringAddr, err)
		}
		t.Cleanup(func() {
			if err := squatter.Close(); err != nil {
				t.Errorf("closing the ring-address squatter: %v", err)
			}
		})
	})
	if occupied != 1 {
		t.Fatalf("the hook occupied the ring address %d times, want 1", occupied)
	}
	if qs == nil || addr == "" {
		t.Fatalf("fixture returned service %v at %q", qs, addr)
	}
}
