package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ring"
)

// The mixed-mode cluster tests: a node whose store is sealed (encryption.mode
// on or require) beside a node whose store is plaintext. They are the sealed-to-plaintext check at
// the current tree and the at-rest-encryption spec's §5.5: every path that
// moves a bucket's data from the sealed node to the plaintext one must refuse,
// naming the peer and the way out, and the plaintext node must end up holding
// nothing. Each path has its own test, because each is a different sender.

// sealNode configures cfg as a sealed node in mode under its own key file, so
// two sealed nodes of one test cluster never share a KEK or a node master.
func sealNode(t testing.TB, cfg *config.Config, mode string, seed byte) {
	t.Helper()
	keyDir := t.TempDir()
	keyPath := filepath.Join(keyDir, "kek")
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = seed + byte(i)
	}
	if err := os.WriteFile(keyPath, rawKey, 0o600); err != nil {
		t.Fatalf("writing key file: %v", err)
	}
	cfg.Encryption.Keystore = "keyfile"
	cfg.Encryption.KeyFile = keyPath
	cfg.Encryption.Mode = mode
}

// newMixedCluster starts one node per mode at replication factor rf: "" is a
// plaintext node, "on" and "require" are sealed ones. The background rebalance
// sweep is off on every node, so a test moves data only by the step it names.
func newMixedCluster(t *testing.T, rf int, modes ...string) *testCluster {
	t.Helper()
	return newTestClusterWith(t, len(modes), rf, func(index int, cfg *config.Config) {
		cfg.Server.AutoRebalance = false
		if modes[index] != "" {
			sealNode(t, cfg, modes[index], byte(0x40+0x10*index))
		}
	})
}

// printable drops the BSON framing an error frame's payload carries around its
// message, so a logged refusal reads as the sentence it is.
func printable(answer string) string {
	return strings.Map(func(r rune) rune {
		if r < ' ' || r == 0xfffd {
			return -1
		}
		return r
	}, answer)
}

// TestRequireNodeRefusesToAdmitAPlaintextPeer: encryption.mode=require refuses
// a plaintext joiner, as the proposer and as a voter, names it and the fix, and
// leaves the membership where it was. A sealed joiner is admitted.
func TestRequireNodeRefusesToAdmitAPlaintextPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	assertJoinRefusal := func(t *testing.T, err error, joiner string) {
		t.Helper()
		t.Logf("join refused with: %v", err)
		for _, want := range []string{joiner, "encryption.mode=require", "is not encrypted", "fresh data directory"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the join refusal does not say %q: %v", want, err)
			}
		}
	}

	t.Run("as the proposer", func(t *testing.T) {
		tc := newMixedCluster(t, 1, "require")
		defer tc.stop()
		ports := reserveNodePorts(t)
		startJoinTarget(t, tc, ports, tc.token, func(cfg *config.Config) { cfg.Server.AutoRebalance = false })
		requiring := tc.nodes[0].server.core.cluster
		err := requiring.proposeJoin(ctx, ports.ringNode())
		if err == nil {
			t.Fatalf("a node in encryption.mode=require admitted the plaintext node %s", ports.ringAddr)
		}
		assertJoinRefusal(t, err, ports.ringAddr)
		if requiring.Epoch() != InitialEpoch || len(requiring.Members()) != 1 {
			t.Errorf("the refused join changed the membership: epoch %d, %d members", requiring.Epoch(), len(requiring.Members()))
		}
	})

	t.Run("as a voter", func(t *testing.T) {
		tc := newMixedCluster(t, 1, "on", "require")
		defer tc.stop()
		ports := reserveNodePorts(t)
		startJoinTarget(t, tc, ports, tc.token, func(cfg *config.Config) { cfg.Server.AutoRebalance = false })
		proposer, voter := tc.nodes[0].server.core.cluster, tc.nodes[1].server.core.cluster
		newcomer := ports.ringNode()

		proposed := append(append([]ring.Node{}, voter.Members()...), newcomer)
		_, err := voter.acceptMembershipChange(acceptRequestOf(tc.addrs[0], InitialEpoch+1, proposed,
			Peer{ID: newcomer.ID, Addr: newcomer.Addr}))
		if err == nil {
			t.Fatalf("a voter in encryption.mode=require accepted the plaintext node %s", newcomer.ID)
		}
		assertJoinRefusal(t, err, newcomer.ID)

		// Two members need both votes, so the voter's refusal fails the join.
		if err := proposer.proposeJoin(ctx, newcomer); err == nil {
			t.Fatalf("the join committed over the refusal of the encryption.mode=require voter")
		}
		if voter.Epoch() != InitialEpoch || len(voter.Members()) != 2 {
			t.Errorf("the refused join changed the voter's membership: epoch %d, %d members", voter.Epoch(), len(voter.Members()))
		}
	})

	t.Run("a sealed joiner is admitted", func(t *testing.T) {
		tc := newMixedCluster(t, 1, "require")
		defer tc.stop()
		ports := reserveNodePorts(t)
		startJoinTarget(t, tc, ports, tc.token, func(cfg *config.Config) {
			cfg.Server.AutoRebalance = false
			sealNode(t, cfg, "on", 0x90)
		})
		requiring := tc.nodes[0].server.core.cluster
		if err := requiring.proposeJoin(ctx, ports.ringNode()); err != nil {
			t.Fatalf("a node in encryption.mode=require refused a sealed joiner: %v", err)
		}
		if requiring.Epoch() != InitialEpoch+1 {
			t.Errorf("epoch after admitting a sealed joiner = %d, want %d", requiring.Epoch(), InitialEpoch+1)
		}
	})
}

// TestRequireNodeWillNotJoinThroughAPlaintextSeed is the other direction: a
// plaintext cluster adds a node in encryption.mode=require, and that node must
// not take its membership from the plaintext seed. Both sides are told why.
func TestRequireNodeWillNotJoinThroughAPlaintextSeed(t *testing.T) {
	tc := newMixedCluster(t, 1, "")
	defer tc.stop()
	seed := tc.nodes[0].server.core.cluster
	ports := reserveNodePorts(t)
	newcomer := ports.ringNode()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := seed.proposeJoin(ctx, newcomer); err != nil {
		t.Fatalf("the plaintext seed adding the node: %v", err)
	}
	joiner := startJoinTarget(t, tc, ports, tc.token, func(cfg *config.Config) {
		cfg.Server.AutoRebalance = false
		sealNode(t, cfg, "require", 0xa0)
	})
	requiring := joiner.server.core.cluster

	err := requiring.peerFor(mustNode(t, requiring, tc.addrs[0])).gossip(ctx)
	if err == nil {
		t.Fatalf("a node in encryption.mode=require exchanged membership with the plaintext seed %s", tc.addrs[0])
	}
	t.Logf("the joining node refused with: %v", err)
	for _, want := range []string{tc.addrs[0], "encryption.mode=require", "is not encrypted", "fresh data directory"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal on the joining node does not say %q: %v", want, err)
		}
	}
	if requiring.Epoch() != InitialEpoch {
		t.Errorf("the node adopted epoch %d from the plaintext seed; it must stay at %d", requiring.Epoch(), InitialEpoch)
	}

	err = seed.peerFor(newcomer).gossip(ctx)
	if err == nil {
		t.Fatalf("the node in encryption.mode=require accepted the plaintext seed's gossip")
	}
	t.Logf("the plaintext seed was told: %v", err)
	if !strings.Contains(err.Error(), "encryption.mode=require") {
		t.Errorf("the plaintext seed is not told why it was refused: %v", err)
	}
}
