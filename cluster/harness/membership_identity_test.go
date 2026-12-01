package harness_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// identityNodes is a one-node cluster whose leader asks late identities who they are.
func identityNodes(t *testing.T, late int) (*harness.Cluster, *wire.Node) {
	t.Helper()
	c := harness.NewCluster(t, 1, harness.Options{Late: late, NoDetection: true})
	return c, c.Node(c.AwaitLeader(10 * time.Second))
}

func askCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestAJoinerServesIdentityBeforeItIsAMember: a node started to be joined holds no cluster state
// and still answers the leader's identity request, with the facts the join needs.
func TestAJoinerServesIdentityBeforeItIsAMember(t *testing.T) {
	c, leader := identityNodes(t, 1)
	joiner := c.OpenJoiner()
	got, err := leader.AskIdentity(askCtx(t), joiner, c.Addr(joiner))
	if err != nil {
		t.Fatalf("asking an unjoined node who it is: %v", err)
	}
	if got.ID != joiner || got.Addr != c.Addr(joiner) || got.Incarnation < 1 {
		t.Fatalf("identity %+v, want %s at %s with an incarnation", got, joiner, c.Addr(joiner))
	}
	if got.ClusterID != [16]byte{} || got.HoldsRaftState || got.Witness {
		t.Fatalf("an unjoined node reports cluster %x, state %v, witness %v; it holds none", got.ClusterID, got.HoldsRaftState, got.Witness)
	}
	if want := c.Node(joiner).Identity().Incarnation; got.Incarnation != want {
		t.Fatalf("incarnation %d, the node's own is %d", got.Incarnation, want)
	}
}

// TestIdentityIsRefusedToAnUnpinnedKey: a caller whose key no node pins is refused at TLS, and a
// pinned key speaking as a node it is not (n1's name, another key) is refused at the handshake;
// neither reaches the identity handler. A member that the cluster has reached answers only its own
// members (owner ruling 2026-11-23: no member answers a node it does not know), so a non-member is
// refused even under its own id.
func TestIdentityIsRefusedToAnUnpinnedKey(t *testing.T) {
	c, _ := identityNodes(t, 0)
	// Nine bytes: IDENTITY_REQUEST is [nonce:8][flags:1] since the BUG-0870 guard, and the 8-byte form
	// is refused. All zero is nonce 0 with the admit bit clear, so the served ask admits nothing.
	request := transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindIdentityRequest}, Body: make([]byte, 9)}
	for name, rogue := range map[string]*harness.Rogue{
		"an unpinned key":             c.NewUnpinnedRogue("ghost"),
		"a pinned key speaking as n1": c.NewRogue("n1", false),
	} {
		_, err := rogue.Call("n1", transport.ChannelIdentity, request)
		var refusal *transport.WireError
		if err == nil || errors.As(err, &refusal) {
			t.Errorf("%s reached the identity handler (err %v); the connection must be dropped first", name, err)
		}
	}
	// [BREAK: AdmitIdentity admits any key on a node the cluster has reached]: a ghost under its
	// own id is a non-member and is not answered.
	if reply, err := c.NewRogue("ghost", false).Call("n1", transport.ChannelIdentity, request); err == nil {
		t.Errorf("a member answered a non-member's identity request: %+v", reply.Env)
	}
}

// TestAnIdentityReplyNamingAnotherIdIsRefused (I1): the operator typed an id no member has, at
// the address of a node that is another one. The node is not a member, so it is dialled under no
// key; it answers, the reply says who it is, and the join is refused naming the fix.
// [BREAK: skip the node_id compare in verifyIdentity].
func TestAnIdentityReplyNamingAnotherIdIsRefused(t *testing.T) {
	c, leader := identityNodes(t, 1)
	other := c.OpenJoiner()
	_, err := leader.AskIdentity(askCtx(t), "ghost", c.Addr(other))
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeClusterMismatch {
		t.Fatalf("asking %s as ghost: %v, want CLUSTER_MISMATCH", other, err)
	}
	for _, want := range []string{"says it is " + other + ", not ghost", "Nothing was changed", "run 'nodes'", "'join ghost@" + c.Addr(other) + "'"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("I1 text lacks %q:\n%s", want, refusal.Message)
		}
	}
}

// TestAnIdentityAskOfAMemberIsHeldToItsCommittedKey: the operator typed a member's id at the
// address of another node. A member is dialled under the key its row committed, so the node at
// that address, which holds another key, is never asked anything: the dial fails in the TLS
// handshake and the statement says nothing was changed. [BREAK: dial a member under no key].
func TestAnIdentityAskOfAMemberIsHeldToItsCommittedKey(t *testing.T) {
	c, leader := identityNodes(t, 1)
	other := c.OpenJoiner()
	_, err := leader.AskIdentity(askCtx(t), "n1", c.Addr(other))
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, "Nothing was changed") {
		t.Fatalf("asking member n1 at the address of %s: %v, want the refusal of a node that did not answer", other, err)
	}
	if strings.Contains(refusal.Message, "says it is") {
		t.Fatalf("the node at the other address was asked who it is under a key that is not n1's: %s", refusal.Message)
	}
}

// TestAnUnansweredIdentityRequestSaysNothingWasChanged (I5).
func TestAnUnansweredIdentityRequestSaysNothingWasChanged(t *testing.T) {
	c, leader := identityNodes(t, 1)
	// The late node's key is pinned but nothing listens for it: it was never opened.
	_, err := leader.AskIdentity(askCtx(t), "n2", c.Addr("n2"))
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, "Nothing was changed") {
		t.Fatalf("asking a node that is not running: %v", err)
	}
}

// TestAnAlreadyBootstrappedNodeNamesAnotherCluster: a node that started a cluster of its own
// answers only that cluster's members (owner ruling 2026-11-23), so it refuses the other leader's
// connection before any reply, and the join is refused naming that cause and the fix.
func TestAnAlreadyBootstrappedNodeNamesAnotherCluster(t *testing.T) {
	c, leader := identityNodes(t, 1)
	alone := c.OpenBootstrapped()
	c.Await("the lone node to commit its own cluster", 15*time.Second, func() bool { return c.Node(alone).State().StateSeq > 0 })
	_, err := leader.AskIdentity(askCtx(t), alone, c.Addr(alone))
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "belong to another cluster") || !strings.Contains(refusal.Message, "Nothing was changed") {
		t.Fatalf("asking a node of another cluster: %v", err)
	}
}
