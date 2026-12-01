package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// clusterOf is node index's cluster.
func clusterOf(tc *testCluster, index int) *Cluster {
	return tc.nodes[index].server.core.cluster
}

// peerOf is node from's peer for node to.
func peerOf(t *testing.T, tc *testCluster, from, to int) *peer {
	t.Helper()
	c := clusterOf(tc, from)
	return c.peerFor(mustNode(t, c, tc.addrs[to]))
}

// waitListedBy waits until every node in indexes lists the database.
func waitListedBy(t *testing.T, tc *testCluster, database string, indexes ...int) {
	t.Helper()
	for _, index := range indexes {
		node := tc.nodes[index]
		pollUntil(t, fmt.Sprintf("node %d lists database %q", index+1, database), func() bool { return listsDatabase(t, node, database) })
	}
}

// holdsKeyIn reports whether a node's own store holds key in database/bucket.
func holdsKeyIn(node *testNode, database, bucket, key string) bool {
	resp, err := node.server.core.Find(FindRequest{Database: database, Bucket: bucket, Key: key})
	return err == nil && resp != nil && resp.Found
}

// bucketOwnedIn returns a bucket name, prefix000 to prefix999, that node
// index owns in database.
func bucketOwnedIn(t *testing.T, tc *testCluster, index int, database, prefix string) string {
	t.Helper()
	c := clusterOf(tc, index)
	for attempt := 0; attempt < 1000; attempt++ {
		name := fmt.Sprintf("%s%03d", prefix, attempt)
		if c.ownsBucket(placementOf(database, name)) {
			return name
		}
	}
	t.Fatalf("setup: no bucket name %s000..%s999 in %q is owned by node %d", prefix, prefix, database, index+1)
	return ""
}

// restartableJoiner is a joiner whose process a test can replace. Its one
// cleanup stops whichever process is current, so no Service is stopped twice
// (a second Stop waits on a closed store for ever).
type restartableJoiner struct {
	node  *testNode
	ports *testNodePorts
}

// joinNewcomer adds the node reserved in ports through node via, starts it,
// and brings its membership up to via's.
func joinNewcomer(t *testing.T, tc *testCluster, via int, ports *testNodePorts) *restartableJoiner {
	t.Helper()
	viaCluster := clusterOf(tc, via)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := viaCluster.proposeJoin(ctx, ports.ringNode()); err != nil {
		t.Fatalf("proposeJoin: %v", err)
	}
	dir := t.TempDir()
	if err := SaveClusterToken(dir, ClusterToken{Token: tc.token, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatalf("save joiner token: %v", err)
	}
	newcomer := ports.ringNode()
	trustJoinerFingerprint(t, tc, newcomer.Addr, dir)
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = dir
	cfg.Server.Listen = newcomer.Addr
	cfg.Server.NodeID = newcomer.ID
	cfg.Server.ReplicationFactor = tc.rf
	cfg.HashRing.SeedNodes = append(append([]string{}, tc.addrs...), newcomer.Addr)
	cfg.HashRing.SeedFingerprints = append([]string(nil), tc.fingerprints...)
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	cfg.Logging.Output = "stderr"
	cfg.TCP.Listen = ports.driver.Addr().String()
	// The test pulls what it needs (pulledFromOwner). A sweep would pull a
	// copy a late drop deleted straight back from its owner, which hides the
	// loss behind a fresh copy.
	cfg.Server.AutoRebalance = false
	joiner := &restartableJoiner{ports: ports}
	joiner.start(t, cfg)
	// Every member adopts the join now: a member left on the earlier epoch
	// refuses the newcomer's gossip and addresses it nothing until a later
	// round of its own gossip, which no fixed wait bounds.
	members := []*Cluster{joiner.cluster()}
	for index, node := range tc.nodes {
		if index != via && node.server != nil {
			members = append(members, clusterOf(tc, index))
		}
	}
	for _, member := range members {
		if err := member.reconcileMembership(viaCluster.self.ID, viaCluster.memberNodes(), viaCluster.memberIDs(), viaCluster.Epoch()); err != nil {
			t.Fatalf("bring %s's membership to %s's: %v", member.self.ID, viaCluster.self.ID, err)
		}
	}
	t.Cleanup(joiner.stop)
	return joiner
}

func (j *restartableJoiner) start(t *testing.T, cfg *config.Config) {
	t.Helper()
	srv, err := NewService(cfg, quietLogger())
	if err != nil {
		t.Fatalf("new joining node: %v", err)
	}
	srv.driverListener = j.ports.driver
	srv.internodeListener = j.ports.internode
	// Healthy by default, as in testCluster.startNode (BUG-0553).
	setCapacityProbes(t, srv.core, harnessProbes)
	if err := srv.LoadCatalog(); err != nil {
		t.Fatalf("load the joiner's catalog: %v", err)
	}
	if err := startWithRetry(srv, 3*time.Second); err != nil {
		t.Fatalf("start the joiner: %v", err)
	}
	// A restart finds the user already there, which is not a failure.
	if err := srv.core.SeedRootUser(testRootUser, testRootPassword); err != nil {
		t.Logf("seed the joiner's root user: %v", err)
	}
	j.node = &testNode{cfg: cfg, addr: j.ports.ringAddr, server: srv, client: dialAddr(t, j.ports.driver.Addr().String())}
}

func (j *restartableJoiner) stop() {
	if j.node.client != nil {
		_ = j.node.client.Close()
		j.node.client = nil
	}
	if j.node.server != nil {
		_ = j.node.server.Stop()
		j.node.server = nil
	}
}

func (j *restartableJoiner) cluster() *Cluster { return j.node.server.core.cluster }

// createRefusalOf returns the message of a create bucket's answer that is a
// refusal — an error frame, or a response that says it did not succeed — and
// fails the test on a success.
func createRefusalOf(t *testing.T, frame *transport.Frame) string {
	t.Helper()
	if frame.Opcode == transport.OpError {
		var refused ErrorResponse
		if err := bson.Unmarshal(frame.Payload, &refused); err != nil {
			t.Fatalf("decode the error frame: %v", err)
		}
		return refused.Message
	}
	var created CreateBucketResponse
	if err := bson.Unmarshal(frame.Payload, &created); err != nil {
		t.Fatalf("decode the create's answer: %v", err)
	}
	if created.Success {
		t.Fatalf("the create was answered as a success: %q", created.Message)
	}
	return created.Message
}
