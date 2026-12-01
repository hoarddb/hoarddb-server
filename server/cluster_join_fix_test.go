package server

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestClusterAddResolvesBareAddress is the regression test for defect B:
// `join host:port` (no identity) must record the target's announced
// identity — not identity=address, or a NODE_ID-configured node can never
// adopt the entry, and the joiner must actually converge onto the new
// epoch instead of being unable to recognise itself. The probe must also
// fail loudly for an unreachable target.
func TestClusterAddResolvesBareAddress(t *testing.T) {
	tc := newTestCluster(t, 1, 2)
	defer tc.stop()

	ports := reserveNodePorts(t)
	ja := ports.ringAddr

	// Joiner announcing a real NODE_ID. Its seeds deliberately do NOT list
	// its own address: memberList would then re-derive self identity from
	// the bare seed and announce address identity instead, which is the
	// address-identity mode (also legitimate, but not what this test pins).
	jonerDir := t.TempDir()
	if err := SaveClusterToken(jonerDir, ClusterToken{
		Token:     tc.token,
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("save joiner token: %v", err)
	}
	// The bare-address probe dials the joiner, so node 0 must pin it; the
	// joiner pins the seed it was configured with.
	trustJoinerFingerprint(t, tc, ja, jonerDir)
	joinerCfg := config.DefaultConfig()
	joinerCfg.Storage.DataDir = jonerDir
	joinerCfg.Server.Listen = ja
	joinerCfg.Server.NodeID = "itest-join"
	joinerCfg.Server.ReplicationFactor = 2
	joinerCfg.HashRing.SeedNodes = []string{tc.addrs[0]}
	joinerCfg.HashRing.SeedFingerprints = []string{tc.fingerprints[0]}
	joinerCfg.Metrics.Enabled = false
	joinerCfg.Audit.Enabled = false
	joinerCfg.Logging.Output = "stderr"
	// The driver listener is unconditional now (no TCP.Enabled to skip it
	// with); give this joiner its own port like startJoinTarget does, so it
	// does not collide with any other node's fixed default (7433).
	joinerCfg.TCP.Listen = ports.driver.Addr().String()
	joiner, err := NewService(joinerCfg, quietLogger())
	if err != nil {
		t.Fatalf("new joiner: %v", err)
	}
	joiner.driverListener = ports.driver
	joiner.internodeListener = ports.internode
	setCapacityProbes(t, joiner.core, harnessProbes)
	if err := startWithRetry(joiner, 3*time.Second); err != nil {
		t.Fatalf("start joiner: %v", err)
	}
	t.Cleanup(func() { _ = joiner.Stop() })

	// Bare address: the CLI form `join 127.0.0.1:4443`.
	respFrame := tc.frame(0, transport.OpClusterAdd, &ClusterAddRequest{Address: ja})
	if respFrame.Opcode == transport.OpError {
		t.Fatalf("cluster add with a bare address failed: %s", respFrame.Payload)
	}
	var addResp ClusterAddResponse
	if err := bson.Unmarshal(respFrame.Payload, &addResp); err != nil {
		t.Fatalf("decode add response: %v", err)
	}
	if !addResp.Success {
		t.Fatalf("cluster add not successful: %s", addResp.Error)
	}

	// The ring must contain the target's announced identity, not the
	// address string it was dialed by.
	oc0 := tc.nodes[0].server.core.cluster
	recorded := false
	for _, m := range oc0.memberNodes() {
		if m.Addr == ja {
			recorded = true
			if m.ID != "itest-join" {
				t.Fatalf("member recorded as %q, want %q (the target's announced NODE_ID)", m.ID, "itest-join")
			}
		}
	}
	if !recorded {
		t.Fatal("added member not found in the member set")
	}

	// The circle closes: the joiner can reconcile onto the epoch-2 set
	// that names itself — before the probe this failed with "node identity
	// X is not a member" and the join never converged.
	jc := joiner.core.cluster
	if err := jc.reconcileMembership(tc.addrs[0], oc0.memberNodes(), oc0.memberIDs(), oc0.Epoch()); err != nil {
		t.Fatalf("joiner resync after bare-address add: %v", err)
	}
	if jc.Epoch() != InitialEpoch+1 {
		t.Fatalf("joiner epoch = %d, want %d (it must recognise itself in the adopted set)", jc.Epoch(), InitialEpoch+1)
	}

	// Negative: an unreachable bare address fails with the explicit remedy.
	dead := fabricatedMemberAddr(t)
	deadFrame := tc.frame(0, transport.OpClusterAdd, &ClusterAddRequest{Address: dead})
	if deadFrame.Opcode != transport.OpError {
		t.Fatalf("add of unreachable %s answered %s; want a named error", dead, deadFrame.Opcode)
	}
	if !strings.Contains(string(deadFrame.Payload), "identity") {
		t.Fatalf("unreachable-add error %q does not explain the explicit identity form", deadFrame.Payload)
	}
}
