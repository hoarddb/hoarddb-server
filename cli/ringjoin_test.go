package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ringclient"
	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestJoinStatementPrintsTheServersResultLine: join and promote print the server's line as it is,
// send the node and address the statement names, and let a refusal through unchanged.
func TestJoinStatementPrintsTheServersResultLine(t *testing.T) {
	session, fake := u52Session()
	fake.membership = ring.MembershipResult{Epoch: 2, StateSeq: 9, Result: "Added node-b@127.0.0.1:4443 as a member: joining, then active when it holds the slots it will own (epoch 2)"}
	ctx := context.Background()
	for _, statement := range []string{"join node-b@127.0.0.1:4443 --key-id SHA256:3b1f0c9e2d7a6b5c4f3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d3c2b1a", "promote node-b"} {
		output, err := session.Execute(ctx, statement)
		if err != nil || strings.Join(output.Lines, "\n") != fake.membership.Result {
			t.Errorf("%s printed %q, %v; want the server's line %q", statement, output.Lines, err, fake.membership.Result)
		}
	}
	if got := strings.Join(fake.calls, " | "); got != "join node-b@127.0.0.1:4443 key=SHA256:3b1f0c9e2d7a6b5c4f3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d3c2b1a witness=false | Join | promote node-b | Promote" {
		t.Errorf("the session sent %s", got)
	}
	fake.failures = map[string]error{"Join": &ring.Error{Code: 0x1D, Message: "node node-b is already a member at 127.0.0.1:1, so it cannot be joined again"}}
	_, err := session.Execute(ctx, "join node-b@127.0.0.1:4443 --key-id SHA256:3b1f0c9e2d7a6b5c4f3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d3c2b1a")
	if err == nil || !strings.Contains(err.Error(), "already a member") || ringFailure(err).Exit != 8 {
		t.Errorf("a refusal came back as %v, want the server's text and exit 8", err)
	}
}

// ringJoinPorts returns a free loopback address for a node's peer listener.
func ringJoinPorts(t *testing.T) string {
	t.Helper()
	return freeLoopbackAddress(t)
}

// ringJoinNode is one real server of the transcript's cluster.
type ringJoinNode struct {
	id, listen, driver, fingerprint string
	service                         *server.Service
	// startErrors holds what each start that had to be repeated reported.
	startErrors []error
}

// ringJoinOptions says how ringJoinClusterWith picks a node's addresses and what it publishes.
// A nil pickDriver takes any free loopback address.
type ringJoinOptions struct {
	pickListen, pickDriver func(*testing.T) string
	advertise              bool
}

// ringJoinCluster starts node-a on its own and node-b, node-w (a witness) and node-c with
// node-a in their seed list, every key pinned on every node that must trust it, and returns them.
func ringJoinCluster(t *testing.T) []*ringJoinNode {
	t.Helper()
	return ringJoinClusterOn(t, ringJoinPorts)
}

// ringJoinClusterOn is ringJoinCluster with the way a node's peer address is chosen given, so a
// test can hand it an address that is already taken.
func ringJoinClusterOn(t *testing.T, pickListen func(*testing.T) string) []*ringJoinNode {
	t.Helper()
	return ringJoinClusterWith(t, ringJoinOptions{pickListen: pickListen})
}

// ringJoinClusterWith is ringJoinClusterOn with the choice of how a driver address is picked and
// whether each node publishes it in the cluster state (tcp.advertise). On this loopback ring a member publishes
// its loopback driver address without it too; advertise states it explicitly, as the routing
// test's members must be reachable.
func ringJoinClusterWith(t *testing.T, options ringJoinOptions) []*ringJoinNode {
	t.Helper()
	if options.pickDriver == nil {
		options.pickDriver = freeLoopbackAddress
	}
	nodes := []*ringJoinNode{{id: "node-a"}, {id: "node-b"}, {id: "node-w"}, {id: "node-c"}}
	dirs := map[string]string{}
	for _, node := range nodes {
		dirs[node.id] = t.TempDir()
		_, fingerprint, err := transport.MakeServerTLSConfig(filepath.Join(dirs[node.id], "keys"))
		if err != nil {
			t.Fatal(err)
		}
		node.fingerprint = fingerprint
	}
	for _, node := range nodes {
		node.service = startRingJoinNode(t, node, nodes[0], dirs[node.id], options)
	}
	return nodes
}

// startRingJoinNode starts one node of the cluster, choosing its peer and driver addresses. A bind
// that fails because the port was taken between choosing and binding starts the node again on
// fresh addresses in an emptied data directory, the node's key apart. Start opens the ring node
// before it binds the driver listener, so a first node whose later bind failed has
// already founded its cluster under the peer address it was given; started again on that
// directory it would listen on the new address while the cluster names the old one.
func startRingJoinNode(t *testing.T, node, first *ringJoinNode, dir string, options ringJoinOptions) *server.Service {
	t.Helper()
	const attempts = 10
	for range attempts {
		node.listen, node.driver = options.pickListen(t), options.pickDriver(t)
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = dir
		cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
		cfg.Server.NodeID, cfg.Server.Listen, cfg.TCP.Listen = node.id, node.listen, node.driver
		cfg.Cluster.Enabled = true
		if options.advertise {
			cfg.TCP.Advertise = node.driver
		}
		cfg.Cluster.Witness = node.id == "node-w"
		// The first node lists nobody; the others list it and wait to be joined. No node is given
		// another's key: join --key-id names each joiner's.
		if node != first {
			cfg.HashRing.SeedNodes = []string{"node-a@" + first.listen}
		}
		service, err := server.NewService(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatalf("%s: %v", node.id, err)
		}
		if node == first {
			// The cluster's first administrator comes from the root task, as cmd/server arms it.
			if err := service.BootstrapUsers("root", "live-test-password", true, "HOARDDB_ROOT_PASSWORD"); err != nil {
				t.Fatal(err)
			}
		}
		err = service.Start()
		if errors.Is(err, syscall.EADDRINUSE) {
			node.startErrors = append(node.startErrors, err)
			_ = service.Stop()
			emptyRingJoinDir(t, dir)
			continue
		}
		if err != nil {
			t.Fatalf("starting %s: %v", node.id, err)
		}
		t.Cleanup(func() { _ = service.Stop() })
		return service
	}
	t.Fatalf("no free loopback ports for %s in %d attempts", node.id, attempts)
	return nil
}

// emptyRingJoinDir removes everything a failed start left in dir except keys, the node's TLS key:
// its fingerprint was read before the first start and is what join --key-id names.
func emptyRingJoinDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == "keys" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
}

// TestARingJoinNodeWhosePeerPortIsTakenStartsOnAnother: the port a test picks is released before
// the server binds it, so another process can take it in between (the gate's parallel packages
// did, twice). The peer address of node-b is taken here when it is handed out; the cluster must
// still come up.
func TestARingJoinNodeWhosePeerPortIsTakenStartsOnAnother(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	calls := 0
	pick := func(t *testing.T) string {
		calls++
		if calls == 2 {
			return taken.Addr().String()
		}
		return ringJoinPorts(t)
	}
	nodes := ringJoinClusterOn(t, pick)
	if len(nodes) != 4 || nodes[1].listen == taken.Addr().String() {
		t.Fatalf("node-b listens on %s, the address that was taken", nodes[1].listen)
	}
}

// TestARingJoinFirstNodeWhoseStartFailedAfterItsRingOpenedIsReachedAtItsSecondAddress: node-a's
// first start opens its ring node on its peer address, which founds the cluster under that
// address, and then fails to bind the driver listener (its port is held here). The fixture starts
// node-a again on fresh addresses; the cluster must name node-a at the address it listens on, or a
// joined member dials the first one for the password key and is refused there ("dial control peer
// ...: connection refused" until the login wait of
// TestTheCLIUserStatementsWorkThroughAClusterMember ran out). Two things now prevent that, and
// either is enough: the fixture empties the directory, and a sole member that opens at a new
// address moves its own committed address (cluster.Raft.UpdateOwnAddress).
func TestARingJoinFirstNodeWhoseStartFailedAfterItsRingOpenedIsReachedAtItsSecondAddress(t *testing.T) {
	firstListen, firstDriver := "", ""
	pickListen := func(t *testing.T) string {
		listen := ringJoinPorts(t)
		if firstListen == "" {
			firstListen = listen
		}
		return listen
	}
	pickDriver := func(t *testing.T) string {
		if firstDriver != "" {
			return freeLoopbackAddress(t)
		}
		held, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("SCENARIO NOT REACHED: holding node-a's first driver port: %v", err)
		}
		t.Cleanup(func() { _ = held.Close() })
		firstDriver = held.Addr().String()
		return firstDriver
	}
	nodes := ringJoinClusterWith(t, ringJoinOptions{pickListen: pickListen, pickDriver: pickDriver})
	// The driver listener is bound after the ring node opens, so a refusal of that address is
	// the proof that the failed start had already founded the cluster.
	if failed := nodes[0].startErrors; len(failed) == 0 || !strings.Contains(failed[0].Error(), firstDriver+" (tcp.listen)") {
		t.Fatalf("SCENARIO NOT REACHED: node-a's first start did not fail at its held driver address %q; failed starts: %v", firstDriver, failed)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	rootA := ringUsersDial(t, nodes[0].driver, "root", "live-test-password", 30*time.Second)
	if _, err := rootA.Join(ctx, nodes[1].id, nodes[1].listen, nodes[1].fingerprint, false); err != nil {
		t.Fatalf("join node-b: %v", err)
	}
	listing := ringRecord(ctx, NewRingSession(ringAPIAt(t, nodes[0].driver, "root", "live-test-password")), []string{"nodes"})
	// 'nodes' prints the driver address a member publishes, which a member on a loopback ring
	// does: node-a's row must name the driver address of its second start, and nothing may name
	// the peer address the failed first start founded the cluster under.
	if strings.Contains(listing, firstListen) || !strings.Contains(listing, nodes[0].driver) {
		t.Errorf("the cluster names node-a at its first address %s, or not at %s, where its driver listener is:\n%s", firstListen, nodes[0].driver, listing)
	}
	// node-b fetches the password key from node-a at the address the cluster names.
	ringUsersDial(t, nodes[1].driver, "root", "live-test-password", 30*time.Second)
}

// TestRingJoinTranscript: three joins and nodes on real servers, with real pinned keys, print
// what the golden holds. node-b votes, the witness votes and holds no documents, and node-c
// joins without a vote because the cluster already has its three.
func TestRingJoinTranscript(t *testing.T) {
	nodes := ringJoinCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	session := NewRingSession(ringAPIAt(t, nodes[0].driver, "root", "live-test-password"))
	statements := []string{"join node-b@" + nodes[1].listen + " --key-id " + nodes[1].fingerprint, "join node-w@" + nodes[2].listen + " --key-id " + nodes[2].fingerprint,
		"join node-c@" + nodes[3].listen + " --key-id " + nodes[3].fingerprint, "nodes"}
	transcript := ringRecord(ctx, session, statements)
	for _, node := range nodes[1:] {
		// The addresses are real and different on every run; the golden holds <ADDR>.
		transcript = strings.ReplaceAll(transcript, node.listen, "<ADDR>")
		transcript = strings.ReplaceAll(transcript, node.fingerprint, "<KEY>")
	}
	normal := ringNormalise(transcript, nodes[0].listen)
	assertRingGolden(t, "join-promote", normal)

	lines := strings.Split(transcript, "\n")
	for _, want := range []string{
		"Added node-b@<ADDR> as a member: joining, then active when it holds the slots it will own (epoch 2)",
		"Added node-w@<ADDR> as a witness: it votes and holds no documents (epoch 2)",
		"Added node-c@<ADDR> as a member: joining (not a voter: the cluster already has its 3 voters) (epoch 3)",
	} {
		if !containsLine(lines, want) {
			t.Errorf("the transcript lacks the line %q:\n%s", want, transcript)
		}
	}
	sum := sha256.Sum256([]byte(normal))
	t.Logf("join-promote.golden sha256 %s", hex.EncodeToString(sum[:]))
}

func containsLine(lines []string, want string) bool {
	for _, line := range lines {
		if line == want {
			return true
		}
	}
	return false
}

// ringUsersDial logs in as user on addr over the older client, failing the test unless it works
// within timeout. The join and route tests hand its client to code still on ringclient.
func ringUsersDial(t *testing.T, addr, user, password string, timeout time.Duration) *ringclient.Client {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, err := ringclient.Dial(ctx, ringclient.Options{Addr: addr, Login: ringclient.NewLogin(user, password), Insecure: true})
		cancel()
		if err == nil {
			t.Cleanup(func() { _ = client.Close() })
			return client
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s could not log in on %s within %v: %v", user, addr, timeout, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
