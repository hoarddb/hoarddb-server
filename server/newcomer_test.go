package server

import (
	"context"
	"crypto/tls"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAMemberThatDisagreesStillSetsMismatch: a member of this node's epoch that
// sees another member set at the same epoch is a real divergence, and writes
// still fail closed.
func TestAMemberThatDisagreesStillSetsMismatch(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	first := clusterOf(tc, 0)
	second := clusterOf(tc, 1)

	divergent := []Peer{{ID: first.self.ID, Addr: first.self.Addr}, {ID: second.self.ID, Addr: second.self.Addr}}
	err := first.reconcileMembership(second.self.ID, divergent, []string{first.self.ID, second.self.ID}, first.Epoch())
	if !errors.Is(err, ErrMemberMismatch) {
		t.Errorf("a member that sees another member set at the same epoch answered %v, want ErrMemberMismatch", err)
	}
	if !first.mismatch.Load() {
		t.Errorf("a member's disagreement at the same epoch did not set mismatch")
	}
}

// TestANewcomerIgnoresANewerEpochFromANodeOutsideItsSet is BUG-0704's first
// half. A node started to join is on its seed membership, unconfirmed
// (bootstrapped), and a node the cluster removed keeps following later epochs
// and gossips to it at a higher epoch. The newcomer has no placement to protect
// and adopts nothing from a non-member, so the view is noted and the exchange
// answered: it used to set mismatch and refuse requests forwarded to it as
// owner until the join was adopted. A confirmed member given the same view
// still refuses it and sets the flag (TestMembershipRefusesUninvitedProposal).
func TestANewcomerIgnoresANewerEpochFromANodeOutsideItsSet(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	newcomer := startJoinTarget(t, tc, reserveNodePorts(t), tc.token)
	waiting := newcomer.server.core.cluster
	if !waiting.bootstrapped.Load() {
		t.Fatalf("the node started to join is not marked bootstrapped; the test needs a node no member has confirmed")
	}

	const removed = "removed-node"
	if _, listed := waiting.memberIDSet()[removed]; listed {
		t.Fatalf("%s is in the newcomer's member set; it must be outside it", removed)
	}
	view := make([]Peer, 0, len(tc.addrs)+1)
	for index := range tc.nodes {
		self := clusterOf(tc, index).self
		view = append(view, Peer{ID: self.ID, Addr: self.Addr})
	}
	view = append(view, Peer{ID: removed, Addr: removed})
	ids := make([]string, 0, len(view))
	for _, p := range view {
		ids = append(ids, p.ID)
	}

	epochBefore := waiting.Epoch()
	if err := waiting.reconcileMembership(removed, view, ids, epochBefore+3); err != nil {
		t.Errorf("a newcomer answered a newer epoch from a node outside its set with %v; it has no placement to protect", err)
	}
	if waiting.mismatch.Load() {
		t.Errorf("a newcomer set mismatch on a newer epoch from a node outside its set; it refuses forwarded requests while set")
	}
	if got := waiting.Epoch(); got != epochBefore {
		t.Errorf("the newcomer moved from epoch %d to %d on a non-member's view; it adopts nothing from one", epochBefore, got)
	}

	member := clusterOf(tc, 0)
	if member.bootstrapped.Load() {
		t.Fatalf("node 1 of a ready cluster is still bootstrapped; the confirmed-member half needs a confirmed member")
	}
	defer member.mismatch.Store(false)
	if err := member.reconcileMembership(removed, view, ids, member.Epoch()+3); !errors.Is(err, ErrMemberMismatch) {
		t.Errorf("a confirmed member answered a newer epoch from a node outside its set with %v, want ErrMemberMismatch", err)
	}
	if !member.mismatch.Load() {
		t.Errorf("a confirmed member did not set mismatch on a newer epoch from a node outside its set")
	}
}

// keptByItsFounder is TestANewcomerServesOnceTheJoinIsAdopted's placement: a
// bucket name of the form kept%03d that the same founder owns on the founders'
// ring and once joiner joins it. A name that moves between two founders is
// answered, while its new owner takes it over, with the designed retryable
// "ownership ... is moving to this node" refusal (BUG-0487), which is not the
// routing the test is about.
func keptByItsFounder(t *testing.T, founders []string, joiner string) (string, bool) {
	t.Helper()
	before := ringWith(t, 3, founders...)
	joined := ringWith(t, 3, append(append([]string(nil), founders...), joiner)...)
	return findBucketName("kept", func(name string) bool {
		owner := ownerOn(joined, name)
		return owner != joiner && owner == ownerOn(before, name)
	})
}

// TestTheNewcomerReadBucketKeepsItsOwner (BUG-0487): on a recorded draw the
// first name the joiner does not own moves from one founder to another, the
// placement whose read was refused "ownership ... is moving" in a gate run.
// The test's placement picks a name its founder keeps. Red where the
// placement is only "not owned by the joiner".
func TestTheNewcomerReadBucketKeepsItsOwner(t *testing.T) {
	founders := []string{"127.0.0.1:40472", "127.0.0.1:45080", "127.0.0.1:38968"}
	joiner := "127.0.0.1:35544"
	before := ringWith(t, 3, founders...)
	joined := ringWith(t, 3, append(append([]string(nil), founders...), joiner)...)
	notTheJoiners := bucketNamed(t, "kept", func(name string) bool { return ownerOn(joined, name) != joiner })
	if ownerOn(before, notTheJoiners) == ownerOn(joined, notTheJoiners) {
		t.Fatalf("the reproducer's draw is not what it needs: %s keeps its owner %s", notTheJoiners, ownerOn(joined, notTheJoiners))
	}
	name, found := keptByItsFounder(t, founders, joiner)
	if !found {
		t.Fatalf("no name of the form kept000 keeps its founder on the draw %v + %s", founders, joiner)
	}
	if was, now := ownerOn(before, name), ownerOn(joined, name); was != now || now == joiner {
		t.Errorf("the placement chose %s, owned by %s before the join and %s after: its read meets a take-over", name, was, now)
	}
}

// agreedWith reports whether peerID has agreed with c's view since boot.
func agreedWith(c *Cluster, peerID string) bool {
	c.viewConfirmMu.Lock()
	defer c.viewConfirmMu.Unlock()
	_, agreed := c.viewAgreed[peerID]
	return agreed
}

// TestANewcomerPairThatMeetsFirstJoiningASingleNodeStaysBootstrapped is the
// same case left to the dials: the second newcomer can reach the first from
// its start. Under the first rule, majority and no dissent *so far*, it
// confirmed whenever the first's agreement arrived before the member's dispute
// (8 runs in 10). Under the coordinator's ruling (spec §16, F-A) a
// bootstrapped peer's agreement does not count, whatever the order.
func TestANewcomerPairThatMeetsFirstJoiningASingleNodeStaysBootstrapped(t *testing.T) {
	tc := newTestCluster(t, 1, 3)
	defer tc.stop()
	firstPorts, secondPorts := reserveNodePorts(t), reserveNodePorts(t)
	seeds := append(append([]string{}, tc.addrs...), firstPorts.ringAddr, secondPorts.ringAddr)
	withBothSeeds := func(cfg *config.Config) { cfg.HashRing.SeedNodes = append([]string(nil), seeds...) }
	first := startJoinTarget(t, tc, firstPorts, tc.token, withBothSeeds)
	var secondDir string
	second := startJoinTargetPrepared(t, tc, secondPorts, tc.token, func(srv *Service) {
		secondDir = srv.core.config.Storage.DataDir
		pinNodeKey(t, srv.core.cluster, first.cfg.Storage.DataDir, first.addr)
		pinNodeKey(t, first.server.core.cluster, secondDir, secondPorts.ringAddr)
	}, withBothSeeds)
	time.Sleep(3 * time.Second)
	for _, newcomer := range []*testNode{first, second} {
		if !newcomer.server.core.cluster.bootstrapped.Load() {
			t.Errorf("newcomer %s confirmed its view while the one member disputes it", newcomer.addr)
		}
	}
}

// TestAStaticClusterConfirmsOnlyOnceEveryFounderHasAnswered: the founders of
// a new cluster are all bootstrapped, so none can confirm another by its
// agreement; they confirm when every member of the view has answered and all
// agree (spec §16, F-A). Two of three agreeing is not enough while the third
// is silent; once it answers, all three confirm.
func TestAStaticClusterConfirmsOnlyOnceEveryFounderHasAnswered(t *testing.T) {
	const silent = 2
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	held := func(inner peerConn) peerConn { return &heldAllConn{peerConn: inner, release: release} }
	tc := startTestClusterTuned(t, 3, 3, nil, func(index int, c *Cluster) {
		// SeedNodes is the fixture's address list, and an address is a
		// node's identity in this fixture.
		silentID := c.s.config.HashRing.SeedNodes[silent]
		for _, seed := range c.s.config.HashRing.SeedNodes {
			if seed != c.self.ID && (index == silent || seed == silentID) {
				wrapPeerConn(c.peerFor(ring.Node{ID: seed, Addr: seed}), held)
			}
		}
	})
	defer tc.stop()

	first, second := clusterOf(tc, 0), clusterOf(tc, 1)
	deadline := time.Now().Add(20 * time.Second)
	// Met, or already confirmed (which forgets who agreed): the failure below.
	met := func(founder, other *Cluster) bool {
		return agreedWith(founder, other.self.ID) || !founder.bootstrapped.Load()
	}
	for !met(first, second) || !met(second, first) {
		if time.Now().After(deadline) {
			t.Fatalf("test setup: founders 1 and 2 never exchanged gossip")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for round := 0; round < 3; round++ {
		first.wakeGossip()
		second.wakeGossip()
		time.Sleep(200 * time.Millisecond)
	}
	for index := range tc.nodes {
		if !clusterOf(tc, index).bootstrapped.Load() {
			t.Fatalf("founder %d confirmed while founder %d has not answered: 2 bootstrapped founders of 3 agreeing is not a confirmation",
				index+1, silent+1)
		}
	}

	close(release)
	released = true
	deadline = time.Now().Add(20 * time.Second)
	for index := range tc.nodes {
		founder := clusterOf(tc, index)
		for founder.bootstrapped.Load() {
			if time.Now().After(deadline) {
				t.Fatalf("founder %d is still bootstrapped after every founder answered and agreed", index+1)
			}
			founder.wakeGossip()
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// pinNodeKey pins, on c, the certificate kept in dir for the node at addr.
func pinNodeKey(t *testing.T, c *Cluster, dir, addr string) {
	t.Helper()
	paths, _, err := transport.LoadOrCreateKeys(filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatalf("load %s's keys: %v", addr, err)
	}
	certificate, err := tls.LoadX509KeyPair(paths.Cert, paths.Key)
	if err != nil {
		t.Fatalf("load %s's certificate: %v", addr, err)
	}
	publicKey, err := transport.ParseEd25519PublicKey(certificate)
	if err != nil {
		t.Fatalf("parse %s's public key: %v", addr, err)
	}
	internodeAddr, err := transport.InternodePeerAddr(addr)
	if err != nil {
		t.Fatalf("derive %s's internode address: %v", addr, err)
	}
	if err := c.knownServers.Trust(internodeAddr, publicKey); err != nil {
		t.Fatalf("pin %s: %v", addr, err)
	}
}

// TestANewcomerWaitingForJoinDoesNotTakeItsMembersForDown is build report
// F-E: a newcomer whose members answer with the member set it is not yet in
// waits for 'join'. That answer is not a failure of the exchange, so it must
// not record the members unreachable — which, after a while, logged "peer has
// been unreachable … run 'remove-node'" about healthy members.
func TestANewcomerWaitingForJoinDoesNotTakeItsMembersForDown(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	newcomer := startJoinTarget(t, tc, reserveNodePorts(t), tc.token)
	waiting := newcomer.server.core.cluster
	deadline := time.Now().Add(20 * time.Second)
	for !waiting.viewDisputed.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("test setup: the newcomer never heard a member answer")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for round := 0; round < 3; round++ {
		waiting.wakeGossip()
		time.Sleep(200 * time.Millisecond)
	}
	for index := range tc.nodes {
		member := clusterOf(tc, index).self
		if since, down := waiting.peerFor(member).downSince(); down {
			t.Errorf("the newcomer recorded member %s unreachable since %s; it answered, with a membership the newcomer is not in yet",
				member.ID, since.Format(time.RFC3339))
		}
	}
	if waiting.mismatch.Load() {
		t.Errorf("the newcomer is in membership mismatch while it waits for 'join'")
	}
}

// removeLastNode stops the last node of a cluster and removes it through node
// 0, then waits until every survivor lists the removal in its history. It
// returns the removed node's ID.
func removeLastNode(t *testing.T, tc *testCluster) string {
	t.Helper()
	last := len(tc.nodes) - 1
	removedID := tc.addrs[last]
	tc.stopNodeKeepingData(last)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := clusterOf(tc, 0).proposeRemoval(ctx, removedID); err != nil {
		t.Fatalf("removing %s: %v", removedID, err)
	}
	if !eventually(func() bool {
		for index := range last {
			survivor := clusterOf(tc, index)
			if nodeListed(survivor.Members(), removedID) ||
				!slices.ContainsFunc(survivor.removedInHistory(), func(n ring.Node) bool { return n.ID == removedID }) {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the survivors never adopted the removal of %s", removedID)
	}
	return removedID
}

// laterViewFrom builds the member list a removed node that kept following
// epochs would send: the survivors plus a joiner, without the removed node.
func laterViewFrom(tc *testCluster, survivors int) ([]Peer, []string) {
	view := make([]Peer, 0, survivors+1)
	ids := make([]string, 0, survivors+1)
	for index := range survivors {
		self := clusterOf(tc, index).self
		view = append(view, Peer{ID: self.ID, Addr: self.Addr})
		ids = append(ids, self.ID)
	}
	view = append(view, Peer{ID: "a-joiner", Addr: "a-joiner"})
	ids = append(ids, "a-joiner")
	return view, ids
}

// TestAConfirmedMemberIgnoresANewerEpochFromANodeItRemoved is BUG-0707. A
// confirmed member one epoch behind hears from a node it has itself seen
// removed, which keeps following later epochs. That node holds no placement and
// the member knows why it is outside the set, so the view is noted and the
// exchange answered; it used to set mismatch. A stranger in neither the set nor
// the history still sets the flag.
func TestAConfirmedMemberIgnoresANewerEpochFromANodeItRemoved(t *testing.T) {
	tc := newTestCluster(t, 4, 3)
	defer tc.stop()
	setGossipSkip(t, func(string, string, string) bool { return true })
	removedID := removeLastNode(t, tc)
	member := clusterOf(tc, 0)
	if member.bootstrapped.Load() {
		t.Fatalf("the survivor is bootstrapped; the test needs a confirmed member")
	}
	view, ids := laterViewFrom(tc, 3)

	epochBefore := member.Epoch()
	if err := member.reconcileMembership(removedID, view, ids, epochBefore+1); err != nil {
		t.Errorf("a confirmed member answered a newer epoch from a node it removed with %v; the node holds no placement", err)
	}
	if member.mismatch.Load() {
		t.Errorf("a confirmed member set mismatch on a newer epoch from a node it removed; it refuses direct writes while set")
	}
	if got := member.Epoch(); got != epochBefore {
		t.Errorf("the member moved from epoch %d to %d on a removed node's view; it adopts nothing from one", epochBefore, got)
	}

	defer member.mismatch.Store(false)
	if err := member.reconcileMembership("stranger", view, ids, member.Epoch()+1); !errors.Is(err, ErrMemberMismatch) {
		t.Errorf("a confirmed member answered a newer epoch from a stranger with %v, want ErrMemberMismatch", err)
	}
	if !member.mismatch.Load() {
		t.Errorf("a confirmed member did not set mismatch on a newer epoch from a stranger")
	}
}

// TestARemovedNodeAddedBackIsNoLongerInTheRemovedHistory pins what makes the
// BUG-0707 guard safe for a node removed and then added again under the same
// id: removedInHistory lists only nodes that are not members now, so once a
// member has adopted the add the node is a member again, the guard never
// applies to its gossip, and a view from it at a newer epoch is adopted by the
// ordinary resync. The guard ignores a removed node only while the member has
// not yet seen the add, when the member adopts nothing from a non-member
// either way.
func TestARemovedNodeAddedBackIsNoLongerInTheRemovedHistory(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	const back = 2
	removedID := tc.addrs[back]
	base := tc.stopNodeKeepingData(back)
	survivor := clusterOf(tc, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := survivor.proposeRemoval(ctx, removedID); err != nil {
		t.Fatalf("removing %s: %v", removedID, err)
	}
	tc.bringMembershipTo(t, survivor)
	if !slices.ContainsFunc(survivor.removedInHistory(), func(n ring.Node) bool { return n.ID == removedID }) {
		t.Fatalf("setup: %s is not in the removed history after its removal", removedID)
	}
	if err := survivor.proposeJoin(ctx, ring.Node{ID: removedID, Addr: removedID}); err != nil {
		t.Fatalf("adding %s back: %v", removedID, err)
	}
	tc.bringMembershipTo(t, survivor)
	tc.nodes[back] = tc.startNode(back, base, tc.token)
	tc.bringMembershipTo(t, survivor)

	if !nodeListed(survivor.Members(), removedID) {
		t.Fatalf("setup: %s is not a member after it was added back", removedID)
	}
	if slices.ContainsFunc(survivor.removedInHistory(), func(n ring.Node) bool { return n.ID == removedID }) {
		t.Errorf("%s is a member again but still in the removed history; the guard would ignore its gossip", removedID)
	}
}
