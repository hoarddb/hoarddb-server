package wire

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/cluster/trusttest"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAPeerAskingWhileTheNodeOpensIsToldItIsOpening: [BUG-0912: the internode listener is bound
// before the store opens, and the peer network that answers on it is built after, so an identity
// request that arrives in between waited with no answer until the asker's deadline. The network is
// now built first and answers "still opening; retry shortly"]. Red while the request gets no reply.
func TestAPeerAskingWhileTheNodeOpensIsToldItIsOpening(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	storeHeld, release := make(chan struct{}), make(chan struct{})
	beforeStoreOpen = func(string) {
		close(storeHeld)
		<-release
	}
	t.Cleanup(func() { beforeStoreOpen = nil })
	opened := make(chan *Node, 1)
	go func() {
		node, openErr := OpenNode(context.Background(), NodeConfig{Dir: t.TempDir(), NodeID: "joiner", Cluster: &ClusterOptions{
			Listener: listener, InsecureTestOnly: true, Join: true, RaftLogger: hclog.NewNullLogger()}})
		if openErr != nil {
			t.Errorf("opening the joiner: %v", openErr)
		}
		opened <- node
	}()
	<-storeHeld

	asker := transport.NewChannelClient(addr, transport.ChannelIdentity, func() transport.Handshake {
		return transport.Handshake{NodeID: "leader"}
	})
	t.Cleanup(func() { _ = asker.Close() })
	request := transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindIdentityRequest}, Body: make([]byte, 9)}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, askErr := asker.Call(ctx, request)
	var refusal *transport.WireError
	if !errors.As(askErr, &refusal) || !strings.Contains(refusal.Message, "retry shortly") {
		t.Errorf("an identity request while the node opens got %v; want a refusal that says to retry shortly", askErr)
	}

	close(release)
	if node := <-opened; node != nil {
		t.Cleanup(func() { _ = node.Close() })
	}
}

// TestJoinNamesAStartingNodeAndSaysToRetry: [BUG-0912: a refusal "still opening" from the asked node
// was worded as "may not be running"; it says to wait a few seconds and run the same statement].
func TestJoinNamesAStartingNodeAndSaysToRetry(t *testing.T) {
	cause := &transport.WireError{Code: transport.ErrInternal, Message: errStarting.Error()}
	text := identityUnreachable("node-4", "192.0.2.4:7000", cause).Error()
	for _, want := range []string{"node-4 is still starting", "Nothing was changed", "join node-4@192.0.2.4:7000"} {
		if !strings.Contains(text, want) {
			t.Errorf("refusal %q does not contain %q", text, want)
		}
	}
	if strings.Contains(text, "EOF") {
		t.Errorf("refusal %q carries the transport's EOF text", text)
	}
}

// TestAnOpeningNodeTellsOnlyACallerItsPushedLedgerAuthenticates: [BUG-0912 under replication
// admission: a node still opening is started with no peer key, so it reads the identity request
// before it decides. A caller whose pushed ledger replays and names it with the key it
// authenticated with is told "still opening; retry shortly"; one under another key, one that pushes
// no ledger, and one whose ledger is of another cluster than --cluster-identity names are dropped
// with no answer]. Red while the opening node answers every caller, or drops every one.
func TestAnOpeningNodeTellsOnlyACallerItsPushedLedgerAuthenticates(t *testing.T) {
	record, signature, err := trusttest.Genesis([16]byte{7}, "leader", 1, "leader:1")
	if err != nil {
		t.Fatal(err)
	}
	ledger := cluster.Ledger{Genesis: record, GenesisSig: signature}
	ask := func(identity string, from transport.Handshake, pushed *cluster.Ledger) error {
		n := &Node{cfg: NodeConfig{Dir: t.TempDir(), NodeID: "joiner"}, cl: &clusterParts{opts: ClusterOptions{ClusterIdentity: identity}}}
		body := EncodeIdentityRequest(IdentityRequest{Nonce: 1, Admit: true, Ledger: pushed})
		return n.openingAnswer(from, transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindIdentityRequest}, Body: body})
	}
	leader := transport.Handshake{NodeID: "leader", PeerFingerprint: cluster.KeyID(trusttest.Public("leader"))}
	impostor := transport.Handshake{NodeID: "leader", PeerFingerprint: cluster.KeyID(trusttest.Public("impostor"))}
	for _, tc := range []struct {
		name     string
		identity string
		from     transport.Handshake
		pushed   *cluster.Ledger
		want     error
	}{
		{"the leader its ledger names", "", leader, &ledger, errStarting},
		{"the leader, with the identity named", trusttest.AnchorKeyID(), leader, &ledger, errStarting},
		{"another key under the leader's id", "", impostor, &ledger, transport.ErrDropConnection},
		{"no ledger", "", leader, nil, transport.ErrDropConnection},
		{"another cluster than --cluster-identity names", "SHA256:" + strings.Repeat("0", 64), leader, &ledger, transport.ErrDropConnection},
	} {
		if got := ask(tc.identity, tc.from, tc.pushed); !errors.Is(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// tlsNodeConfig is node id's configuration with its own key and nothing else pinned, as a
// production node is, and its address and key id.
func tlsNodeConfig(t *testing.T, dir, id string, join bool) (cfg NodeConfig, addr, keyID string) {
	t.Helper()
	serverCfg, fp, err := transport.MakeServerTLSConfig(filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	trust, err := peer.NewTrust(serverCfg, []string{fp})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg = NodeConfig{Dir: filepath.Join(dir, "data"), NodeID: id, NodeKey: serverCfg.Certificates[0].PrivateKey.(ed25519.PrivateKey),
		Anchor: cluster.AnchorFile{Path: filepath.Join(dir, cluster.AnchorFileName)},
		Cluster: &ClusterOptions{Listener: trust.Listener(listener), TLS: func(_, addr string) (*tls.Config, error) { return trust.ClientConfig(addr) },
			TLSAny: trust.ClientConfigAny, BindTrust: trust.BindCommitted, Join: join, RaftLogger: hclog.NewNullLogger()}}
	return cfg, listener.Addr().String(), fp
}

// TestAJoinSentWhileTheNodeOpensIsToldToRetryAndTheRetryAdmitsIt: [BUG-0912, the operator's path
// under replication admission: two nodes with real keys and no peer key configured. The join is run
// while the new node still opens; the new node can verify the leader only from the ledger the
// leader pushes, and on that answers "still opening", so the statement says to run it again. The
// retry, once the node has opened, registers it under the key the operator named].
func TestAJoinSentWhileTheNodeOpensIsToldToRetryAndTheRetryAdmitsIt(t *testing.T) {
	leaderCfg, _, _ := tlsNodeConfig(t, t.TempDir(), "leader", false)
	leader, err := OpenNode(context.Background(), leaderCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leader.Close() })
	joinerDir := t.TempDir()
	joinerCfg, addr, keyID := tlsNodeConfig(t, joinerDir, "joiner", true)
	storeHeld, release := make(chan struct{}), make(chan struct{})
	beforeStoreOpen = func(dir string) {
		if dir == joinerCfg.Dir {
			close(storeHeld)
			<-release
		}
	}
	t.Cleanup(func() { beforeStoreOpen = nil })
	opened := make(chan *Node, 1)
	go func() {
		node, openErr := OpenNode(context.Background(), joinerCfg)
		if openErr != nil {
			t.Errorf("opening the joiner: %v", openErr)
		}
		opened <- node
	}()
	<-storeHeld
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	join := func() error {
		_, err := NewMembership(leader).Join(ctx, "joiner", addr, keyID, false)
		return err
	}
	if err := join(); err == nil || !strings.Contains(err.Error(), "joiner is still starting") {
		t.Fatalf("a join while the node opens: %v, want the still-starting refusal", err)
	}
	close(release)
	joiner := <-opened
	if joiner == nil {
		t.Fatal("the joiner did not open")
	}
	t.Cleanup(func() { _ = joiner.Close() })
	if err := join(); err != nil {
		t.Fatalf("the retried join: %v", err)
	}
	row, member := reconcileMember(leader.raft.State(), "joiner")
	if !member || cluster.KeyID(row.PublicKey) != keyID {
		t.Fatalf("the retried join committed %+v (member %v), want the joiner under key %s", row, member, keyID)
	}
}
