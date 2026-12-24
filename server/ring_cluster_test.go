package server

import (
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringPeerPort is a peer listen address with the listener already bound on it: the port stays
// bound from the moment a test reserves it until the node binds it, so no other process on the
// host can take it in the gap. A test hands listener to the service (Service.peerListener).
type ringPeerPort struct {
	addr     string
	listener net.Listener
}

// ringClusterPeerPort reserves a loopback address for the peer listener and keeps it bound. A
// test hands the listener to the service, which serves on it instead of binding the address again.
func ringClusterPeerPort(t *testing.T) ringPeerPort {
	t.Helper()
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return ringPeerPort{addr: peer.Addr().String(), listener: peer}
}

// TestRingClusterPeerPortStaysHeldUntilTheServerStarts: the peer port a cluster test reserves is
// still bound when the helper returns it, so nothing else on the host can take it before the node
// binds it; the node then starts on that held listener. Red with a reserve-then-close helper: the
// second listener binds the port, and a node started without the hand-over finds it taken.
func TestRingClusterPeerPortStaysHeldUntilTheServerStarts(t *testing.T) {
	peer := ringClusterPeerPort(t)
	second, err := net.Listen("tcp", peer.addr)
	if err == nil {
		_ = second.Close()
		t.Fatalf("the peer port %s was free when the helper returned it: another process can take it before the node binds it", peer.addr)
	}
	qs := ringClusterService(t, peer, nil, nil)
	ringClusterStart(t, qs)
	if members := qs.ringNode.State().Members; len(members) != 1 || members[0].DataAddr != peer.addr {
		t.Fatalf("committed members %+v, want node-a alone at the held peer port %s", members, peer.addr)
	}
}

// ringClusterWildcardPeerPort is ringClusterPeerPort on every interface, for a test that
// advertises a machine name: config.refuseAdvertiseBeyondListener refuses a loopback listener
// with that pairing, and a real node that advertises its machine address binds every interface.
func ringClusterWildcardPeerPort(t *testing.T) ringPeerPort {
	t.Helper()
	peer, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	addr, ok := peer.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("peer listener address %T is not a TCP address", peer.Addr())
	}
	return ringPeerPort{addr: net.JoinHostPort("0.0.0.0", itoa(addr.Port)), listener: peer}
}

func itoa(n int) string {
	digits := []byte{}
	for ; n > 0; n /= 10 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
	}
	return string(digits)
}

// ringClusterBuffer is a log sink the test reads while the server writes.
type ringClusterBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *ringClusterBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *ringClusterBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ringClusterService builds a cluster-mode service on peer, with edit applied last; the service
// serves on peer's held listener instead of binding the address again.
func ringClusterService(t *testing.T, peer ringPeerPort, logs io.Writer, edit func(*config.Config)) *Service {
	t.Helper()
	var logger *slog.Logger
	if logs != nil {
		logger = slog.New(slog.NewTextHandler(logs, nil))
	}
	qs := newCapacityService(t, func(cfg *config.Config) {
		cfg.Server.NodeID = "node-a"
		cfg.Server.Listen = peer.addr
		cfg.TCP.Listen = "127.0.0.1:0"
		cfg.Cluster.Enabled = true
		if edit != nil {
			edit(cfg)
		}
	}, logger)
	qs.peerListener = peer.listener
	return qs
}

// ringMemberWithRoot starts a one-voter cluster-mode node on dir and peer, and returns it with a
// connection logged in as the bootstrap root. first seeds that root; a restart on the same dir and
// address passes false and finds the root in the replicated state. The caller stops it.
func ringMemberWithRoot(t *testing.T, dir string, peer ringPeerPort, first bool) (*Service, *tcpServerClient) {
	t.Helper()
	qs := newCapacityService(t, func(cfg *config.Config) {
		cfg.Storage.DataDir = dir
		cfg.Server.NodeID = "node-a"
		cfg.Server.Listen = peer.addr
		cfg.TCP.Listen = "127.0.0.1:0"
		cfg.Cluster.Enabled = true
	}, discardLogger())
	qs.peerListener = peer.listener
	if first {
		if err := qs.BootstrapUsers("root", rootTestPassword, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
			t.Fatalf("BootstrapUsers: %v", err)
		}
	}
	if err := qs.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	awaitClusterRoot(t, qs, "root")
	client := dialTCPServer(t, qs.tcpListener.Addr().String())
	client.loginAs("root", rootTestPassword)
	return qs, client
}

func ringClusterStart(t *testing.T, qs *Service) {
	t.Helper()
	if err := qs.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = qs.Stop() })
}

// ringClusterRead dials addr with the client certificate in keyDir (made if absent) and returns the error the first read gives. A timeout means the server accepted the
// certificate and is waiting for the handshake frame.
func ringClusterRead(t *testing.T, addr string, keyDir string) error {
	t.Helper()
	identity, _, err := transport.MakeServerTLSConfig(keyDir)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.Dial("tcp", addr, &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{transport.ALPNFor(transport.ProtocolMajor)},
		Certificates: identity.Certificates, InsecureSkipVerify: true, //nolint:gosec // the server is the system under test
	})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	_, err = conn.Read(make([]byte, 1))
	return err
}

func ringClusterTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// There is no cluster-off case here: this release does not start one. The peer listener a one-node
// cluster binds at server.listen is pinned by TestRingClusterEnabledBindsTheDefaultPeerAddress
// below.

// TestRingClusterEnabledBindsTheDefaultPeerAddress: [GUARD cluster.listen empty binds
// server.listen: a key no member holds is refused once the node has founded its cluster, its own
// key is not; Stop closes the peer listener].
func TestRingClusterEnabledBindsTheDefaultPeerAddress(t *testing.T) {
	peer := ringClusterPeerPort(t)
	qs := ringClusterService(t, peer, nil, nil)
	ringClusterStart(t, qs)
	state := qs.ringNode.State()
	if len(state.Members) != 1 || state.Members[0].ID != "node-a" || state.Members[0].DataAddr != peer.addr {
		t.Fatalf("committed members %+v, want node-a at %s", state.Members, peer.addr)
	}
	if len(state.Voters) != 1 {
		t.Fatalf("voters %v, want node-a alone", state.Voters)
	}
	if err := ringClusterRead(t, peer.addr, filepath.Join(qs.config.Storage.DataDir, "keys")); !ringClusterTimeout(err) {
		t.Fatalf("the node's own key was refused at its own peer listener (a node must admit itself): %v", err)
	}
	if err := ringClusterRead(t, peer.addr, filepath.Join(t.TempDir(), "stranger")); ringClusterTimeout(err) || err == nil {
		t.Fatalf("a key no member holds got past the peer listener (read error %v)", err)
	}
	if err := qs.Stop(); err != nil {
		t.Fatal(err)
	}
	if conn, err := net.DialTimeout("tcp", peer.addr, time.Second); err == nil {
		_ = conn.Close()
		t.Fatal("the peer listener outlived Stop")
	}
}

// TestRingClusterAdvertisesTheConfiguredAddress: [GUARD the committed data address is
// cluster.advertise, not the bound address].
func TestRingClusterAdvertisesTheConfiguredAddress(t *testing.T) {
	peer := ringClusterWildcardPeerPort(t)
	qs := ringClusterService(t, peer, nil, func(cfg *config.Config) { cfg.Cluster.Advertise = "node-a.example.test:4433" })
	ringClusterStart(t, qs)
	if got := qs.ringNode.Identity().DataAddr; got != "node-a.example.test:4433" {
		t.Fatalf("identity data address %q, want the advertised one", got)
	}
	if got := qs.ringNode.State().Members[0].DataAddr; got != "node-a.example.test:4433" {
		t.Fatalf("committed data address %q, want the advertised one", got)
	}
}

// TestRingClusterStartupLine: [GUARD the start-up line names id, data_addr, bootstrap or join,
// the node's key id (what join --key-id takes) and the cluster identity, or that it has none yet].
func TestRingClusterStartupLine(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     string
		identity string
		edit     func(*testing.T, *config.Config)
	}{
		{"bootstrap", "mode=bootstrap", "cluster_identity=SHA256:", func(*testing.T, *config.Config) {}},
		{"join", "mode=join", "none yet", func(t *testing.T, cfg *config.Config) {
			cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:1"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := ringClusterPeerPort(t)
			var logs ringClusterBuffer
			qs := ringClusterService(t, peer, &logs, func(cfg *config.Config) { tc.edit(t, cfg) })
			ringClusterStart(t, qs)
			var line string
			for _, candidate := range strings.Split(logs.String(), "\n") {
				if strings.Contains(candidate, "entry-ring node open") {
					line = candidate
				}
			}
			if joined := strings.Contains(tc.mode, "join"); joined != (len(qs.ringNode.State().Members) == 0) {
				t.Errorf("mode %s but the node committed members %+v: only a joining node waits with none", tc.mode, qs.ringNode.State().Members)
			}
			for _, want := range []string{"id=node-a", "data_addr=" + peer.addr, tc.mode, "key_id=SHA256:", tc.identity} {
				if !strings.Contains(line, want) {
					t.Errorf("start-up line %q does not contain %q", line, want)
				}
			}
		})
	}
}

// TestRingNodeConfigCarriesTheClusterKeys: [GUARD the node settings come from the server's own
// keys: the dedupe window, and the advertised address and witness flag only in cluster mode].
func TestRingNodeConfigCarriesTheClusterKeys(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = "/data"
	cfg.Replication.DedupeWindow = 77
	cfg.Replication.ReplWindow = 9
	cfg.Cluster.Enabled, cfg.Cluster.Witness = true, true
	cfg.Cluster.Advertise = "node-a.example.test:4433"
	got := ringNodeConfig(cfg)
	if got.ReplWindow != 9 {
		t.Fatalf("ring node config window %d, want replication.repl_window 9", got.ReplWindow)
	}
	if got.DedupeWindow != 77 || !got.Witness || got.Advertise != "node-a.example.test:4433" {
		t.Fatalf("ring node config %+v", got)
	}
}

// TestRingStartNoticeSaysOnlyWhatIsTrue: [GUARD a joined member restarting with its seeds still
// configured is not told it waits to be joined; a node that just minted a cluster is told so once].
func TestRingStartNoticeSaysOnlyWhatIsTrue(t *testing.T) {
	for _, tc := range []struct {
		name       string
		joining    bool
		minted     bool
		members    int
		seeds      int
		wantTopic  string
		wantAdvice bool
	}{
		{"waiting to be joined", true, false, 0, 1, "serves its peers only once a member admits it", true},
		{"joined member restarts", true, false, 3, 1, "", false},
		{"fresh bootstrap", false, true, 1, 0, "started a new cluster", false},
		{"fresh bootstrap with seeds", false, true, 1, 1, "started a new cluster", true},
		{"bootstrap node restarts", false, false, 1, 0, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notice, fix, _ := ringStartNotice(tc.joining, tc.minted, tc.members, tc.seeds, "node-d", "192.0.2.4:4433")
			if tc.wantTopic == "" && (notice != "" || fix != "") {
				t.Fatalf("notice %q, fix %q, want none", notice, fix)
			}
			if tc.wantTopic != "" && !strings.Contains(notice, tc.wantTopic) {
				t.Fatalf("notice %q, want the %q notice", notice, tc.wantTopic)
			}
			if got := strings.Contains(fix, "hash_ring.seed_nodes"); got != tc.wantAdvice {
				t.Fatalf("fix %q names hash_ring.seed_nodes=%v, want %v", fix, got, tc.wantAdvice)
			}
			if !tc.wantAdvice && fix != "" {
				t.Fatalf("fix %q, want no join advice", fix)
			}
			// BUG-0870: the node cannot tell a new node from a member that lost its data, so the fix
			// names the statement for the first and the truth for the second.
			if tc.joining && tc.wantTopic != "" {
				for _, want := range []string{"'join node-d@192.0.2.4:4433 --key-id <key id>'", "if node-d was a member that lost its data", "keep the ring directory you moved aside", "'replace-node node-d --with node-d@192.0.2.4:4433 --key-id <key id>'"} {
					if !strings.Contains(fix, want) {
						t.Errorf("fix %q lacks %q", fix, want)
					}
				}
			}
		})
	}
}

// TestRingStartNoticeLevelFollowsSeeds: [BUG-1214 a first start with no seeds logs the
// new-cluster line at INFO without the join advice; a start with seeds configured that still
// mints a cluster warns with the advice].
func TestRingStartNoticeLevelFollowsSeeds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		joining    bool
		minted     bool
		members    int
		seeds      int
		wantLevel  slog.Level
		wantNotice bool
		wantAdvice bool
	}{
		{"no seeds", false, true, 1, 0, slog.LevelInfo, true, false},
		{"seeds configured, still minted", false, true, 1, 1, slog.LevelWarn, true, true},
		{"waiting to be joined", true, false, 0, 1, slog.LevelWarn, true, true},
		{"joined member restarts", true, false, 3, 1, slog.LevelInfo, false, false},
		{"bootstrap node restarts", false, false, 1, 0, slog.LevelInfo, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notice, fix, level := ringStartNotice(tc.joining, tc.minted, tc.members, tc.seeds, "node-d", "192.0.2.4:4433")
			if level != tc.wantLevel {
				t.Errorf("level = %v, want %v (notice %q, fix %q)", level, tc.wantLevel, notice, fix)
			}
			if got := notice != ""; got != tc.wantNotice {
				t.Errorf("notice %q present=%v, want %v", notice, got, tc.wantNotice)
			}
			if got := strings.Contains(fix, "hash_ring.seed_nodes"); got != tc.wantAdvice {
				t.Errorf("fix %q names hash_ring.seed_nodes=%v, want %v", fix, got, tc.wantAdvice)
			}
			if !tc.wantAdvice && fix != "" {
				t.Errorf("fix %q, want no join advice", fix)
			}
		})
	}
	for _, tc := range []struct {
		name       string
		selfSeed   bool
		wantLevel  string
		wantAdvice bool
	}{
		{"no seeds", false, "level=INFO", false},
		{"seeds configured, still minted", true, "level=WARN", true},
	} {
		t.Run("logged/"+tc.name, func(t *testing.T) {
			peer := ringClusterPeerPort(t)
			var logs ringClusterBuffer
			qs := ringClusterService(t, peer, &logs, func(cfg *config.Config) {
				if tc.selfSeed {
					cfg.HashRing.SeedNodes = []string{"node-a@" + peer.addr}
				}
			})
			ringClusterStart(t, qs)
			var line string
			for _, candidate := range strings.Split(logs.String(), "\n") {
				if strings.Contains(candidate, "started a new cluster") {
					line = candidate
				}
			}
			if line == "" {
				t.Fatalf("the start logged no new-cluster line:\n%s", logs.String())
			}
			if !strings.Contains(line, tc.wantLevel) {
				t.Errorf("new-cluster line is %q, want %s", line, tc.wantLevel)
			}
			if got := strings.Contains(line, "hash_ring.seed_nodes"); got != tc.wantAdvice {
				t.Errorf("new-cluster line %q names hash_ring.seed_nodes=%v, want %v", line, got, tc.wantAdvice)
			}
		})
	}
}

// TestRingClusterPublishesTheClientAddress: [GUARD a cluster node started with tcp.advertise commits it as its client
// address, on the host of its cluster.advertise; with tcp.advertise unset and a loopback tcp.listen it commits none].
func TestRingClusterPublishesTheClientAddress(t *testing.T) {
	qs := ringClusterService(t, ringClusterWildcardPeerPort(t), nil, func(cfg *config.Config) {
		cfg.Cluster.Advertise = "node-a.example.test:4433"
		cfg.TCP.Advertise = "node-a.example.test:7433"
	})
	ringClusterStart(t, qs)
	row := qs.ringNode.State().Members[0]
	if row.ClientAddr != "node-a.example.test:7433" || row.DataAddr != "node-a.example.test:4433" {
		t.Fatalf("committed member %+v, want client node-a.example.test:7433 beside data node-a.example.test:4433", row)
	}
	plain := ringClusterService(t, ringClusterPeerPort(t), nil, nil)
	ringClusterStart(t, plain)
	if got := plain.ringNode.State().Members[0].ClientAddr; got != "" {
		t.Fatalf("a loopback tcp.listen with no tcp.advertise committed client address %q", got)
	}
}

// TestRingClusterRefusesAnAdvertiseOnAnotherHost: [GUARD tcp.advertise on a different host than cluster.advertise stops
// the start and the message names tcp.advertise and the host rule].
func TestRingClusterRefusesAnAdvertiseOnAnotherHost(t *testing.T) {
	// The listener binds every interface so the start reaches the host rule below: on a loopback
	// listener the advertise refusal (BUG-1092) answers first, and this test would assert a
	// refusal it was not written for.
	qs := ringClusterService(t, ringClusterWildcardPeerPort(t), nil, func(cfg *config.Config) {
		cfg.Cluster.Advertise = "node-a.example.test:4433"
		cfg.TCP.Advertise = "elsewhere.example.test:7433"
	})
	err := qs.Start()
	if err == nil {
		_ = qs.Stop()
		t.Fatal("a node started with a client address on another host")
	}
	for _, want := range []string{"tcp.advertise", "elsewhere.example.test:7433", "node-a.example.test:4433", "cluster.advertise"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not mention %q", err, want)
		}
	}
}

// TestRingNodeConfigCarriesTheRetentionCheck: replication.retention_check_seconds reaches the
// ring node as the ticker that drives the retention pass and the dedupe sweep.
func TestRingNodeConfigCarriesTheRetentionCheck(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = "/data"
	cfg.Replication.RetentionCheckSeconds = 120
	if got := ringNodeConfig(cfg).RetentionCheck; got != 120*time.Second {
		t.Fatalf("ring node config RetentionCheck = %v, want replication.retention_check_seconds 120s", got)
	}
}
