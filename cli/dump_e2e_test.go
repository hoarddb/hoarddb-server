package cli

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/server"
)

// closedTCPAddr returns an address nothing listens on, for a test that needs
// a connection to be refused. The port is bound but never listened on: the
// kernel keeps it for this socket until the test ends, so no other process can
// be given it between this call and the dial, and a connection is still
// refused (BUG-0201). It must never be handed to a server: startLoopbackService
// binds 127.0.0.1:0 instead.
func closedTCPAddr(t *testing.T) string {
	t.Helper()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("creating the probe socket: %v", err)
	}
	unix.CloseOnExec(fd)
	t.Cleanup(func() {
		if err := unix.Close(fd); err != nil {
			t.Errorf("closing the probe socket: %v", err)
		}
	})
	// SO_REUSEADDR is deliberately not set: on Linux two sockets that both set
	// it may bind the same address while neither listens, so the port would not
	// be held exclusively.
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("binding the probe socket: %v", err)
	}
	bound, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatalf("reading the probe socket's address: %v", err)
	}
	inet4, ok := bound.(*unix.SockaddrInet4)
	if !ok {
		t.Fatalf("the probe socket bound a %T, want *unix.SockaddrInet4", bound)
	}
	return net.JoinHostPort(net.IP(inet4.Addr[:]).String(), strconv.Itoa(inet4.Port))
}

// TestDeadAddressIsNeverAnotherListener is BUG-0201: the dead address a
// golden dials must stay held by the helper, so no other process can be given
// the port between the helper and the dial. A released port can be bound
// again, and a hoardDB server that took it answers the dial — which is how a
// golden recorded an internode-listener refusal instead of a connection error.
func TestDeadAddressIsNeverAnotherListener(t *testing.T) {
	addr := closedTCPAddr(t)

	ln, err := net.Listen("tcp", addr)
	if err == nil {
		_ = ln.Close()
		t.Fatalf("closedTCPAddr released %s: another listener bound it, so the dial can reach whatever holds the port instead of failing", addr)
	}

	dialed, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err == nil {
		_ = dialed.Close()
		t.Fatalf("dial %s succeeded: nothing should accept there", addr)
	}
}

// driverAddressCapture is a slog handler that remembers the address the TCP
// driver listener reports once it is bound. The server exposes no accessor,
// and the log line is the one place a caller that asked for port 0 can learn
// the port the kernel chose, with no gap in which it is unowned.
type driverAddressCapture struct {
	address chan string
}

func (h *driverAddressCapture) Enabled(context.Context, slog.Level) bool { return true }
func (h *driverAddressCapture) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *driverAddressCapture) WithGroup(string) slog.Handler            { return h }
func (h *driverAddressCapture) Handle(_ context.Context, record slog.Record) error {
	if record.Message != "TCP driver listener listening" {
		return nil
	}
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "address" {
			select {
			case h.address <- attr.Value.String():
			default:
			}
			return false
		}
		return true
	})
	return nil
}

// requireClusterMemberDataDir is a ported fixture's acceptance check
// (cluster-always-on spec 7.3, A3-cli). A cluster member keeps its users in the
// cluster's replicated table, so it writes no users.json, and it holds the
// cluster's password key beside the node's other credential files. Both are
// read from the data directory, which is everything a package outside server
// can see of the mode a fixture started in.
func requireClusterMemberDataDir(t *testing.T, dataDir string) {
	t.Helper()
	usersFile := filepath.Join(dataDir, "users.json")
	if _, err := os.Stat(usersFile); err == nil {
		t.Fatalf("the test service wrote %s: a cluster member keeps its users in the cluster's table and writes no users.json, so this fixture still starts a cluster-off node", usersFile)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "auth.cluster.pepper")); err != nil {
		t.Fatalf("the test service has no auth.cluster.pepper in %s, so it did not start as a cluster member: %v", dataDir, err)
	}
}

// TestTheLoopbackTestServiceIsAClusterMember is the ported helper's own test
// (cluster-always-on spec 7.3, A3-cli): every real-server CLI test starts its
// node through startLoopbackService, and after A2a refuses a cluster-off start
// that node must be a one-member cluster.
func TestTheLoopbackTestServiceIsAClusterMember(t *testing.T) {
	_, cfg := startLoopbackService(t, "cluster-member-password", nil)
	requireClusterMemberDataDir(t, cfg.Storage.DataDir)
}

// clusterTestNodeID is the node id every ported CLI fixture starts with. Cluster mode
// refuses a start whose node id is the hostname-derived default (hosts cloned from one image
// share a hostname), and the id is what the fixtures' one member is called.
const clusterTestNodeID = "node-a"

// clusterTestPortAttempts is how many reserved peer ports startLoopbackService and
// startRingTestService try before giving up: the port is free when it is reserved and another
// process can take it before the server binds it.
const clusterTestPortAttempts = 5

// reserveClusterPeerAddr reserves the loopback peer address a fixture's cluster member binds
// and commits (cluster.advertise is unset, so the commit is the address the listener binds).
// The kernel cannot choose it the way it chooses the driver's: a node cannot commit
// 127.0.0.1:0, so the address has to be named before it is owned.
//
// driverAddr is the driver listener's address. Each reservation is closed before the server
// binds, so the kernel may hand the peer the driver's own port, or the port below it, which makes
// the derived node-to-node listener (server.listen plus one) land on the driver's. The config
// refuses either at NewService, which is not an address-in-use a retry would catch (BUG-1146),
// so such a port is drawn again here.
func reserveClusterPeerAddr(t *testing.T, driverAddr string) string {
	t.Helper()
	for {
		addr, err := reserveLoopbackPort()
		if err != nil {
			t.Fatal(err)
		}
		if !peerPortCollides(addr, driverAddr) {
			return addr
		}
	}
}

// peerPortCollides reports whether a peer address on port P would collide with the driver
// listener: the driver is on P itself or on P+1, the node-to-node port derived from server.listen.
// A driver on port 0 has no port yet, so nothing collides with it.
func peerPortCollides(peerAddr, driverAddr string) bool {
	_, peerPort, peerErr := net.SplitHostPort(peerAddr)
	_, driverPort, driverErr := net.SplitHostPort(driverAddr)
	if peerErr != nil || driverErr != nil {
		return false
	}
	peer, peerErr := strconv.Atoi(peerPort)
	driver, driverErr := strconv.Atoi(driverPort)
	if peerErr != nil || driverErr != nil || driver == 0 {
		return false
	}
	return peer == driver || peer+1 == driver
}

// startLoopbackService starts a real server whose driver listener binds
// 127.0.0.1:0, so the port is never named before it is owned, and returns it
// with cfg.TCP.Listen rewritten to the address the kernel chose. The server is
// a one-member cluster (cluster-always-on spec 7.3, A3-cli), so its first
// administrator comes from the root task the way cmd/server arms it, not from
// SeedRootUser, which a cluster member refuses. It stops the server at test end.
func startLoopbackService(t *testing.T, password string, edit func(*config.Config)) (*server.Service, *config.Config) {
	t.Helper()
	for attempt := 1; ; attempt++ {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		cfg.Server.NodeID = clusterTestNodeID
		cfg.TCP.Listen = "127.0.0.1:0"
		cfg.Server.Listen = reserveClusterPeerAddr(t, cfg.TCP.Listen)
		cfg.Cluster.Enabled = true
		// Metrics are on by default on one fixed loopback port, which every test
		// service in this package would try to bind; no test here reads them.
		cfg.Metrics.Enabled = false
		if edit != nil {
			edit(cfg)
		}
		if beforeServerStart != nil {
			beforeServerStart(t, cfg)
		}

		capture := &driverAddressCapture{address: make(chan string, 1)}
		qs, err := server.NewService(cfg, slog.New(capture))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if err := qs.BootstrapUsers("admin", password, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
			t.Fatalf("BootstrapUsers: %v", err)
		}
		err = qs.Start()
		if err != nil {
			// Stop releases the data directory the failed start opened.
			if err := qs.Stop(); err != nil {
				t.Logf("stopping the start that did not come up: %v", err)
			}
			if !errors.Is(err, syscall.EADDRINUSE) || attempt == clusterTestPortAttempts {
				t.Fatalf("starting the loopback test service (attempt %d of %d): %v", attempt, clusterTestPortAttempts, err)
			}
			continue
		}
		t.Cleanup(func() {
			if err := qs.Stop(); err != nil {
				t.Errorf("stopping the loopback service: %v", err)
			}
		})
		select {
		case cfg.TCP.Listen = <-capture.address:
		default:
			t.Fatalf("the server started but did not report its driver listener address")
		}
		// The cluster's first administrator is created through the cluster just after the
		// start, so a dial made now could be told the cluster has no users yet.
		ringDriverDial(t, cfg.TCP.Listen, "admin", password, 30*time.Second)
		return qs, cfg
	}
}

// beforeServerStart, when set, runs after the harness has chosen the server's
// listen address and before the server binds it. A test uses it to play the
// other process that takes that address in the gap.
var beforeServerStart func(t *testing.T, cfg *config.Config)

// newDumpTestServer starts a real hoardDB server (TCP+TLS, on disk) and
// returns a connected, authenticated CLI pointed at it — the same
// connection path the REPL uses, so a statement driven through it exercises
// the real wire protocol end to end, not just the in-process dispatch table.
func newDumpTestServer(t *testing.T) *CLI {
	t.Helper()
	return newDumpTestServerWith(t, nil)
}

// newDumpTestServerWith is newDumpTestServer with the server's configuration
// edited before it starts.
func newDumpTestServerWith(t *testing.T, edit func(*config.Config)) *CLI {
	t.Helper()

	_, cfg := startLoopbackService(t, "dump-e2e-password", edit)

	c := NewCLI(
		WithAddress(cfg.TCP.Listen),
		WithInsecureTLS(true),
		WithCredentials("admin", "dump-e2e-password"),
		WithTerminal(io.Discard),
	)
	if err := c.Connect(); err != nil {
		t.Fatalf("connect to %s: %v", cfg.TCP.Listen, err)
	}
	t.Cleanup(c.Close)
	return c
}

// findBSONFieldType scans a top-level BSON document for fieldName and
// reports its BSON element type. It only understands enough element types
// to locate the "ts" field hoardDB's dump writer produces (DateTime,
// String, Int32, Int64); on any other type it stops scanning rather than
// guessing the value's length, because continuing would misread the
// following bytes as a new field header (staticcheck SA4011).
//
// BSON format: 4-byte length, fields, 0x00 terminator.
// Field format: 1-byte type, null-terminated field name, value.
func findBSONFieldType(docBytes []byte, fieldName string) (typeByte byte, found bool) {
	pos := 4 // Skip the 4-byte length prefix

scan:
	for pos < len(docBytes)-1 {
		elementType := docBytes[pos]
		pos++

		if elementType == 0x00 {
			// Document end
			break
		}

		// Read field name (null-terminated string)
		nameEnd := strings.Index(string(docBytes[pos:]), "\x00")
		if nameEnd == -1 {
			break
		}
		name := string(docBytes[pos : pos+nameEnd])
		pos += nameEnd + 1

		if name == fieldName {
			return elementType, true
		}

		switch elementType {
		case 0x09: // DateTime
			pos += 8 // 8-byte timestamp
		case 0x02: // String
			if pos+4 > len(docBytes) {
				break scan
			}
			strlen := int(binary.LittleEndian.Uint32(docBytes[pos : pos+4]))
			pos += 4 + strlen
		case 0x10: // Int32
			pos += 4
		case 0x12: // Int64
			pos += 8
		default:
			// An unrecognized type's value has unknown length, so there is
			// no safe way to skip it.
			break scan
		}
	}
	return 0, false
}

// TestFindBSONFieldTypeStopsAtUnrecognizedType is the break-the-guard test
// for staticcheck SA4011: findBSONFieldType's default case must exit the
// scan loop, not just its switch. The document below has a single top-level
// field of an unhandled type (0x07, ObjectID) whose payload is crafted to
// look exactly like a nested field named "ts" (type byte 0x02). If the scan
// ever treated that opaque payload as more field headers to read — which is
// what an ineffective `break` does, since it falls out of the switch and
// the loop just keeps going from the same, unadvanced position — it would
// wrongly report a "ts" match here. A correct scan must stop the instant it
// meets a type it does not know how to skip, and report the field not found.
func TestFindBSONFieldTypeStopsAtUnrecognizedType(t *testing.T) {
	doc := []byte{
		0, 0, 0, 0, // length prefix (unused by the scanner)
		0x07,      // field "x": type 0x07 (ObjectID), unrecognized by the scanner
		'x', 0x00, // field name "x\x00"
		0x02, 't', 's', 0x00, // opaque payload shaped like a nested "ts" field header
		0x00, // document terminator
	}

	typeByte, found := findBSONFieldType(doc, "ts")
	if found {
		t.Fatalf("findBSONFieldType: reported ts field with type 0x%02x from inside "+
			"an unrecognized field's opaque payload; the scan should have stopped "+
			"at the unrecognized type instead", typeByte)
	}
}

// TestPeerPortCollides pins the ports reserveClusterPeerAddr draws again (BUG-1146): the
// driver's own port and the one below it, whose derived node-to-node port is the driver's.
func TestPeerPortCollides(t *testing.T) {
	for _, tc := range []struct {
		peer, driver string
		want         bool
	}{
		{"127.0.0.1:40000", "127.0.0.1:40000", true},
		{"127.0.0.1:39999", "127.0.0.1:40000", true},
		{"127.0.0.1:40001", "127.0.0.1:40000", false},
		{"127.0.0.1:40000", "127.0.0.1:0", false},
		{"127.0.0.1:41000", "127.0.0.1:40000", false},
	} {
		if got := peerPortCollides(tc.peer, tc.driver); got != tc.want {
			t.Errorf("peerPortCollides(%q, %q) = %v, want %v", tc.peer, tc.driver, got, tc.want)
		}
	}
}
