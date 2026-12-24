package wire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// startPeerBackoff starts n1's peer network with n2's forward lane in backoff and returns
// n1's network and the count of DUMP_PIN closes n2 receives.
func startPeerBackoff(t *testing.T) (*peer.Network, *atomic.Int32) {
	t.Helper()
	aTLS, aFP, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatalf("making a's TLS config: %v", err)
	}
	bTLS, bFP, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatalf("making b's TLS config: %v", err)
	}
	trustA, err := peer.NewTrust(aTLS, []string{bFP})
	if err != nil {
		t.Fatalf("building a's trust: %v", err)
	}
	trustB, err := peer.NewTrust(bTLS, []string{aFP})
	if err != nil {
		t.Fatalf("building b's trust: %v", err)
	}
	lnB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for n2: %v", err)
	}
	var closes atomic.Int32
	b, err := peer.New(peer.Config{
		Self:     "n2",
		Listener: trustB.Listener(lnB),
		Hello:    func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Addr:     func(string) (string, bool) { return "", false },
		Data: func(_ context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			if req.Env.Kind != transport.KindDumpPin {
				return nil, fmt.Errorf("n2 received kind 0x%02x, want DUMP_PIN", req.Env.Kind)
			}
			closes.Add(1)
			return &transport.Message{
				Env:  transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindDumpPinReply},
				Body: EncodeDumpPinReply(DumpPinReply{Pin: DumpPinClosed}),
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("starting n2's network: %v", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("closing n2's network: %v", err)
		}
	})
	lnA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for n1: %v", err)
	}
	var dials atomic.Int32
	a, err := peer.New(peer.Config{
		Self:        "n1",
		Listener:    trustA.Listener(lnA),
		Hello:       func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} },
		Addr:        func(id string) (string, bool) { return b.Addr().String(), id == "n2" },
		BackoffBase: 300 * time.Millisecond,
		BackoffMax:  time.Second,
		Dial: func(ctx context.Context, _ string, _ transport.Channel, addr string) (net.Conn, error) {
			if dials.Add(1) == 1 {
				return nil, errors.New("dial refused to start the lane's backoff")
			}
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			conf, err := trustA.ClientConfig(addr)
			if err != nil {
				return nil, errors.Join(fmt.Errorf("building TLS config for %s: %w", addr, err), raw.Close())
			}
			conn := tls.Client(raw, conf)
			if err := conn.HandshakeContext(ctx); err != nil {
				return nil, errors.Join(fmt.Errorf("TLS handshake with %s: %w", addr, err), raw.Close())
			}
			return conn, nil
		},
	})
	if err != nil {
		t.Fatalf("starting n1's network: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("closing n1's network: %v", err)
		}
	})
	return a, &closes
}

// startForwardBackoff puts n1's forward lane to n2 into backoff with a refused first dial.
func startForwardBackoff(t *testing.T, a *peer.Network) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.Call(ctx, "n2", transport.ChannelData, peer.LaneForward, transport.Message{
		Env:  transport.Envelope{Version: transport.EnvelopeVersion, Kind: 0x03},
		Body: []byte("start the backoff"),
	})
	if err == nil {
		t.Fatal("the first call to n2 succeeded; want the dial failure that starts the lane's backoff")
	}
	if errors.Is(err, peer.ErrBackoff) {
		t.Fatalf("the first call to n2 was refused with backoff (%v), want the dial failure", err)
	}
}

// TestFailedOpenCloseSurvivesPeerBackoff: an open whose call ends on its timeout leaves the
// member's forward lane in backoff (cluster/peer/network.go Call settles a deadline the peer
// was given a second or longer to meet as a failure). The close of the failed open must retry
// past that transient local refusal within dumpPinTimeout instead of dropping the member's
// pin until its idle drop.
func TestFailedOpenCloseSurvivesPeerBackoff(t *testing.T) {
	a, closes := startPeerBackoff(t)
	startForwardBackoff(t, a)
	node := &Node{
		cfg: NodeConfig{NodeID: "n1"},
		cl: &clusterParts{
			net: a,
			links: &peerLinks{
				self:  "n1",
				net:   a,
				hello: func() transport.Handshake { return transport.Handshake{NodeID: "n1"} },
			},
		},
	}
	var id [16]byte
	id[0] = 1
	node.dumpPinCloseEverywhere(context.Background(), []string{"n2"}, id)
	if got := closes.Load(); got != 1 {
		t.Errorf("the failed-open close sent %d DUMP_PIN close requests to n2, want 1: a lane backoff left by the open's timeout must not drop the close", got)
	}
}

// TestDumpCloseSurvivesPeerBackoff: dump_close fans out through dumpPinFanout, whose close
// branch retries peer.ErrBackoff within dumpPinTimeout as the failed-open close does. A lane
// backoff must not leave the member's pin behind (the dump_close wiring must not fall back to
// a single dumpPinCall).
func TestDumpCloseSurvivesPeerBackoff(t *testing.T) {
	a, closes := startPeerBackoff(t)
	startForwardBackoff(t, a)
	fx := newDumpFixture(t)
	id := dumpID(1)
	fx.mustOpen(id, "ada", dumpDBA)
	state := cluster.ClusterState{
		Epoch:    int64(dumpEpoch),
		StateSeq: 1,
		Members: []cluster.Member{
			{ID: "n1", State: cluster.MemberActive},
			{ID: "n2", State: cluster.MemberActive},
		},
	}
	node := &Node{
		cfg:      NodeConfig{NodeID: "n1"},
		topology: NewClusterTopology("n1", u30iStaticState{state}),
		cl: &clusterParts{
			net: a,
			links: &peerLinks{
				self:  "n1",
				net:   a,
				hello: func() transport.Handshake { return transport.Handshake{NodeID: "n1"} },
			},
			dumps: fx.pins,
		},
	}
	closed, err := node.DumpClose(context.Background(), "ada", id)
	if err != nil {
		t.Fatalf("DumpClose over a backing-off lane: %v", err)
	}
	if got := closes.Load(); got != 1 {
		t.Errorf("dump_close sent %d DUMP_PIN close requests to n2, want 1: a lane backoff must not drop the member's close", got)
	}
	if closed.Nodes != 2 {
		t.Errorf("dump_close counted %d nodes closed, want 2", closed.Nodes)
	}
	if got := fx.pinCount(); got != 0 {
		t.Errorf("the entry still holds %d pins after dump_close, want 0", got)
	}
}
