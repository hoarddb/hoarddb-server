package cluster

import (
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// RU-2 acceptance tests in this package (the ru2-note record): Writes follows the applied
// cluster version (contract R1); the join rule is "contains V" and an acceptor lets a peer that is
// ahead of it bring it up (R6, cluster-version spec 6.2 to 6.5); a node whose applied version is
// below its own Min is held, not loaded, until the cluster brings it up; once the version moves, a
// node that cannot run it is refused; and no range refusal tells an operator to skip a release. The
// levels are stub ranges, as in clusterversion_test.go: the arithmetic does not depend on the
// build's own level.

// TestWritesIsMaxOfTheAppliedVersionAndMin (R1, the rule as a table): a node writes the applied
// cluster version, raised to its own Min, and its Min when it holds no state; Min and Max are what it
// declares, and the Writes it declares is never read. Against: Writes as declared (today's
// RaftConfig.StateRange), and Writes = Max (BuildStateRange).
func TestWritesIsMaxOfTheAppliedVersionAndMin(t *testing.T) {
	for _, tc := range []struct {
		name     string
		declared StateRange
		version  uint8
		want     StateRange
	}{
		{"this release, no state", StateRange{Min: 7, Max: 7, Writes: 7}, 0, StateRange{Min: 7, Max: 7, Writes: 7}},
		{"this release at its own version", StateRange{Min: 7, Max: 7, Writes: 7}, 7, StateRange{Min: 7, Max: 7, Writes: 7}},
		{"the next release, no state", StateRange{Min: 7, Max: 8, Writes: 8}, 0, StateRange{Min: 7, Max: 8, Writes: 7}},
		{"the next release in a cluster at 7", StateRange{Min: 7, Max: 8, Writes: 8}, 7, StateRange{Min: 7, Max: 8, Writes: 7}},
		{"the next release after a finalize to 8", StateRange{Min: 7, Max: 8, Writes: 7}, 8, StateRange{Min: 7, Max: 8, Writes: 8}},
		{"a node below its own Min writes Min", StateRange{Min: 8, Max: 9, Writes: 9}, 7, StateRange{Min: 8, Max: 9, Writes: 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.declared.WritingAt(tc.version); got != tc.want {
				t.Errorf("%+v at applied version %d advertises %+v, want %+v", tc.declared, tc.version, got, tc.want)
			}
		})
	}
}

// TestJoinAdmitsAJoinerWhoseRangeContainsTheClusterVersion (R6, the join rule as a table): the
// leader admits a joiner whose range contains the version it has applied, whatever the joiner writes
// and whatever the two Min values are. Against: Overlaps, which refuses the first row (a stateless
// next-release joiner writes its Min, 7, below the leader's Min, 8), and a rule that judges the
// joiner's Writes, which refuses the last.
func TestJoinAdmitsAJoinerWhoseRangeContainsTheClusterVersion(t *testing.T) {
	for _, tc := range []struct {
		name         string
		version      uint8
		joiner       StateRange
		wantAdmitted bool
	}{
		{"a next-release joiner, cluster at 8", 8, StateRange{Min: 7, Max: 8, Writes: 7}, true},
		{"a next-release joiner, cluster at 7", 7, StateRange{Min: 7, Max: 8, Writes: 7}, true},
		{"this release joining the next release's unfinalized cluster", 7, StateRange{Min: 7, Max: 7, Writes: 7}, true},
		{"a joiner whose Max is below the version", 8, StateRange{Min: 7, Max: 7, Writes: 7}, false},
		{"a joiner whose Min is above the version", 7, StateRange{Min: 8, Max: 9, Writes: 8}, false},
		{"a joiner two releases newer", 7, StateRange{Min: 9, Max: 10, Writes: 9}, false},
		{"a joiner that declares no range", 7, StateRange{}, false},
		{"a joiner whose Writes is below the leader's Min", 8, StateRange{Min: 7, Max: 8, Writes: 7}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := JoinAdmits(tc.version, tc.joiner); got != tc.wantAdmitted {
				t.Errorf("a leader at version %d judging joiner %+v: admitted %v, want %v", tc.version, tc.joiner, got, tc.wantAdmitted)
			}
		})
	}
}

// TestAcceptorAdmitsAPeerThatIsAheadOfIt (R6, the acceptor as a table): Overlaps, except that a
// node does not judge its own Writes when the peer is ahead of it (writes a version above the node's
// applied one that the node still runs, and has applied more state). Rows 1 and 2 are the stateless
// joiner of spec 6.3 and the lagging member of 6.5; row 3 is a held node refused because its
// state_seq is not above the member's, not because it can never be ahead (row 4 is the same handshake
// with the higher state_seq, admitted: the handshake carries no V, so only the ring format at open
// keeps a held node out, note D12); rows 5 and 6 show that a node at V > 0 that is not behind keeps
// its own half. Against: the skip only while the node holds no state (row 2
// refused: the lagging member is stuck for good), and an unconditional skip (rows 3 and 5 admitted).
func TestAcceptorAdmitsAPeerThatIsAheadOfIt(t *testing.T) {
	for _, tc := range []struct {
		name         string
		own          StateRange
		ownVersion   uint8
		ownSeq       uint64
		peer         StateRange
		peerSeq      uint64
		wantAdmitted bool
	}{
		{"a stateless next-release joiner takes the dial of a leader one release ahead", StateRange{Min: 7, Max: 8}, 0, 0, StateRange{Min: 8, Max: 9, Writes: 8}, 10, true},
		{"a lagging next-release member takes the dial of a leader one release ahead", StateRange{Min: 7, Max: 8}, 7, 5, StateRange{Min: 8, Max: 9, Writes: 8}, 10, true},
		{"a member refuses a held node whose state_seq is not above its own", StateRange{Min: 7, Max: 8}, 7, 10, StateRange{Min: 8, Max: 9, Writes: 8}, 9, false},
		{"a member admits a held node whose state_seq is above its own (documented: the handshake carries no V)", StateRange{Min: 7, Max: 8}, 7, 5, StateRange{Min: 8, Max: 9, Writes: 8}, 10, true},
		{"a member already at the peer's version and state_seq admits it (caught up)", StateRange{Min: 7, Max: 8}, 8, 10, StateRange{Min: 8, Max: 9, Writes: 8}, 10, true},
		{"an equal state_seq is not ahead: a peer writing above the node's version is refused (a held node at rest)", StateRange{Min: 7, Max: 8}, 7, 10, StateRange{Min: 8, Max: 9, Writes: 8}, 10, false},
		{"a next-release node after the version moved refuses this release", StateRange{Min: 7, Max: 8}, 8, 10, StateRange{Min: 7, Max: 7, Writes: 7}, 5, false},
		{"this release refuses a peer that writes above its Max, ahead or not", StateRange{Min: 7, Max: 7}, 7, 5, StateRange{Min: 7, Max: 8, Writes: 8}, 10, false},
		{"this release takes the next release before finalize", StateRange{Min: 7, Max: 7}, 7, 5, StateRange{Min: 7, Max: 8, Writes: 7}, 3, true},
		{"a peer that declares no range", StateRange{Min: 7, Max: 7}, 7, 5, StateRange{}, 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AcceptorAdmits(tc.own, tc.ownVersion, tc.ownSeq, tc.peer, tc.peerSeq); got != tc.wantAdmitted {
				t.Errorf("a node declaring %+v at version %d (state_seq %d) judging %+v (state_seq %d): admitted %v, want %v",
					tc.own, tc.ownVersion, tc.ownSeq, tc.peer, tc.peerSeq, got, tc.wantAdmitted)
			}
		})
	}
}

// TestRaftWritesFollowTheAppliedClusterVersion (R1 on a running Raft, in every state RU-2 reaches,
// and across a restart): a node that holds no state advertises its Min; a node at version 1 writes 1
// whatever its declared Writes says; while a committed finalize to 3 is held before the FSM applies
// it, Writes stays 1; once it applies, Range and the handshake (Identity) both say 3; and a restart on
// the same directory says 3 again after the replay, because Writes is derived from the applied
// version and nothing of RU-2's is persisted. A last case pins that Writes reads the published
// version, not the state's: while the format marker cannot be raised the state is at 2 and the node
// still writes 1. Against: Range returning the declared override (Writes 5 here, standing in for a
// build that writes its Max), Writes read from the proposal, and Writes read from the state.
func TestRaftWritesFollowTheAppliedClusterVersion(t *testing.T) {
	declared := StateRange{Min: 1, Max: 5, Writes: 5}

	t.Run("no state", func(t *testing.T) {
		cfg := quickRaft(t, t.TempDir(), "n2")
		cfg.Bootstrap = false
		cfg.StateRange = &StateRange{Min: 2, Max: 3, Writes: 3}
		fresh := openOrFail(t, cfg)
		if got, want := fresh.Range(), (StateRange{Min: 2, Max: 3, Writes: 2}); got != want {
			t.Errorf("a node with no state declares %+v, want %+v (it writes nothing, so it advertises its Min)", got, want)
		}
		if got := fresh.Identity().Writes; got != 2 {
			t.Errorf("a node with no state stamps Writes %d in its handshake, want 2", got)
		}
	})

	t.Run("the published version, not the state's", func(t *testing.T) {
		var mu sync.Mutex
		failing := true
		r := cvReopened(t, t.TempDir(), 2, func(cfg *RaftConfig) {
			cfg.StateRange = &StateRange{Min: 1, Max: 2, Writes: 2}
			cfg.RaiseFormat = func(version uint8) error {
				mu.Lock()
				defer mu.Unlock()
				if failing && version == 2 {
					return errors.New("injected: the format marker could not be written")
				}
				return nil
			}
		})
		if err := cvFinalize(r, 1, 2); err != nil {
			t.Fatal(err)
		}
		if r.State().ClusterVersion != 2 || r.ClusterVersion() != 1 {
			t.Fatalf("SCENARIO NOT REACHED: the state is at %d and %d is published, want 2 and 1", r.State().ClusterVersion, r.ClusterVersion())
		}
		if got := r.Range().Writes; got != 1 {
			t.Errorf("while the raise to 2 fails the node writes %d, want 1 (the published version: its markers still say 1)", got)
		}
		mu.Lock()
		failing = false
		mu.Unlock()
		createDatabase(t, r, "app", 1)
		if got := r.Range().Writes; r.ClusterVersion() != 2 || got != 2 {
			t.Errorf("after the retried raise published %d the node writes %d, want 2", r.ClusterVersion(), got)
		}
	})

	dir := t.TempDir()
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	r := cvReopened(t, dir, 5, func(cfg *RaftConfig) {
		cfg.StateRange = &declared
		cfg.ApplyGate = func(kind byte) {
			if kind == CommandSetClusterVersion {
				once.Do(func() { close(held); <-release })
			}
		}
	})
	if got, want := r.Range(), (StateRange{Min: 1, Max: 5, Writes: 1}); got != want {
		t.Errorf("before any upgrade, at version 1, the node declares %+v, want %+v", got, want)
	}
	done := make(chan error, 1)
	go func() { done <- cvFinalize(r, 1, 3) }()
	<-held
	if got := r.Range().Writes; got != 1 {
		t.Errorf("Writes is %d while the finalize to 3 is committed but not applied, want 1 (the applied version)", got)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the finalize to 3: %v", err)
	}
	if got, want := r.Range(), (StateRange{Min: 1, Max: 5, Writes: 3}); got != want {
		t.Errorf("after the finalize to 3 applied the node declares %+v, want %+v", got, want)
	}
	if got := r.Identity().Writes; got != 3 {
		t.Errorf("after the finalize to 3 applied the handshake stamps Writes %d, want 3", got)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	cfg := quickRaft(t, dir, "n1")
	cfg.StateRange = &declared
	reopened := openOrFail(t, cfg)
	waitFor(t, func() bool { return reopened.IsLeader() && reopened.ClusterVersion() == 3 })
	if got, want := reopened.Range(), (StateRange{Min: 1, Max: 5, Writes: 3}); got != want {
		t.Errorf("restarted on the same directory at version 3 the node declares %+v, want %+v", got, want)
	}
}

// ru2Relisten listens again on addr, a port a closed node just released, retrying while another
// socket holds it for a moment.
func ru2Relisten(t *testing.T, addr string) net.Listener {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		listener, err := net.Listen("tcp", addr)
		if err == nil {
			return listener
		}
		if time.Now().After(deadline) {
			t.Fatalf("listening again on %s: %v", addr, err)
		}
	}
}

// ru2Reopen opens node id on dir again, on its old address, declaring levels.
func ru2Reopen(t *testing.T, dir, id, addr string, levels StateRange, bootstrap bool) *Raft {
	t.Helper()
	cfg := quickRaft(t, dir, id)
	if err := cfg.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Listener, cfg.Bootstrap, cfg.StateRange = ru2Relisten(t, addr), bootstrap, &levels
	return openOrFail(t, cfg)
}

// ru2Joined opens a fresh member n2 declaring levels, joins it to leader's cluster, waits until it
// is active, optionally snapshots it, and closes it. It returns n2's directory and address.
func ru2Joined(t *testing.T, leader *Raft, levels StateRange, snapshot bool) (dir, addr string) {
	t.Helper()
	dir = t.TempDir()
	cfg := quickRaft(t, dir, "n2")
	cfg.Bootstrap = false
	cfg.StateRange = &levels
	addr = cfg.Listener.Addr().String()
	member, err := OpenRaft(cfg)
	if err != nil {
		t.Fatalf("OpenRaft n2: %v", err)
	}
	member.Admit()
	cvJoin(t, leader, cfg)
	waitFor(t, func() bool { row, ok := fsmMember(member.State(), "n2"); return ok && row.State == MemberActive })
	if snapshot {
		if err := member.TakeSnapshot(); err != nil {
			t.Fatalf("n2's snapshot: %v", err)
		}
	}
	if err := member.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, addr
}

// ru2Refused reports whether r's acceptors refused peer.
func ru2Refused(r *Raft, peer string) (RefusedPeer, bool) {
	for _, row := range r.RefusedPeers() {
		if row.NodeID == peer {
			return row, true
		}
	}
	return RefusedPeer{}, false
}

// TestANodeBelowItsMinIsHeldUntilTheClusterReachesIt (R6, the hold): a member joined a cluster at
// version 1 on a build that runs 1 to 2, took a snapshot holding everything it applied, and was
// stopped; it comes back on a build that runs 2 to 3 while the cluster is still at 1 (an upgrade
// without the finalize in between), declaring Writes 3. It restores its state (version 1) and holds
// every command its log had, so today's load rule calls it loaded; it must not be loaded, because it
// cannot act at version 1; it advertises Writes 2 (its Min), and it refuses the leader, which writes
// 1. When the cluster reaches 2 (here a raw SET_CLUSTER_VERSION standing in for the finalize
// statement, which RU-4 builds) the leader writes 2, the two admit each other, the member applies
// version 2 and the hold ends. Against: no hold (the member serves a state at a version it cannot
// run), Writes as declared, and a leader that keeps writing its declared Writes after the version
// moved (the member never catches up).
func TestANodeBelowItsMinIsHeldUntilTheClusterReachesIt(t *testing.T) {
	leader := cvReopened(t, t.TempDir(), 3, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 3, Writes: 1} })
	dir, addr := ru2Joined(t, leader, *cvRange(1, 2), true)
	upgraded := ru2Reopen(t, dir, "n2", addr, StateRange{Min: 2, Max: 3, Writes: 3}, false)
	waitFor(t, func() bool { return upgraded.ClusterVersion() == 1 })
	if got := upgraded.Range().Writes; got != 2 {
		t.Errorf("a node at version 1 that runs 2 to 3 advertises Writes %d, want 2 (its Min)", got)
	}
	// Long enough for today's rule to latch and for the leader to dial: the snapshot covers the
	// whole log, so LoadedNow takes its fast path at once.
	time.Sleep(500 * time.Millisecond)
	if upgraded.LoadedNow() || upgraded.StateLoaded() {
		t.Errorf("a node whose applied version 1 is below its Min 2 is loaded (LoadedNow %v, StateLoaded %v); it must be held until the cluster reaches 2",
			upgraded.LoadedNow(), upgraded.StateLoaded())
	}
	if _, refused := ru2Refused(upgraded, "n1"); !refused {
		t.Errorf("the held node did not refuse the leader, which writes 1 below the held node's Min 2: refused %+v", upgraded.RefusedPeers())
	}

	if err := cvFinalize(leader, 1, 2); err != nil {
		t.Fatalf("the cluster moving to 2: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for upgraded.ClusterVersion() != 2 || !upgraded.StateLoaded() {
		if time.Now().After(deadline) {
			t.Fatalf("after the cluster moved to 2 the held node is at version %d, loaded %v: want version 2 and loaded (the leader writes 2 and the two admit each other)",
				upgraded.ClusterVersion(), upgraded.StateLoaded())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestALaggingMemberIsAdmittedByALeaderOneReleaseAhead (spec 6.5 and test C8): a member on a build
// that runs 1 to 2 joined a cluster at version 1, took a snapshot and stopped; the cluster moved to
// 2; the member comes back first and restores version 1 from its snapshot; then the leader comes back
// on the release after, which runs 2 to 3 and writes 2. The member writes 1, below the leader's Min,
// but the leader is ahead of it (it writes 2, which the member runs, and holds more state), so the
// member takes the leader's dial, catches up to 2, and neither refuses the other. Against: the
// acceptor skipping its own Writes half only while it holds no state, which leaves the member at 1
// for good while it serves its stale state (the review's probe, P1).
//
// The member is also judged, every run, at the moment it has applied the move to 2 but not yet
// published it (the marker seam, between the CLUSTER_VERSION write and the format raise): its state
// is then at the leader's version and the leader's state_seq. A leader dialling in that moment must
// be admitted. Against: version and state_seq read from two sources (the published version with the
// state's state_seq), which judged the caught-up member as behind on version and level on state_seq,
// refused the leader and left a refusal row nothing later cleared (the build's verifier, about half
// of the runs before this check was forced).
func TestALaggingMemberIsAdmittedByALeaderOneReleaseAhead(t *testing.T) {
	leaderDir := t.TempDir()
	leader := cvReopened(t, leaderDir, 3, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 3, Writes: 1} })
	leaderAddr := leader.cfg.Listener.Addr().String()
	memberDir, memberAddr := ru2Joined(t, leader, *cvRange(1, 2), true)
	if err := cvFinalize(leader, 1, 2); err != nil {
		t.Fatalf("the cluster moving to 2 while n2 is down: %v", err)
	}
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}

	member := ru2Reopen(t, memberDir, "n2", memberAddr, StateRange{Min: 1, Max: 2, Writes: 1}, false)
	waitFor(t, func() bool { return member.ClusterVersion() == 1 })

	var window sync.Once
	var windowReached atomic.Bool
	var windowRefusal error
	restore := SetClusterVersionMarkerHooksForTest(nil, func(version uint8) {
		if version != 2 {
			return
		}
		member.fsm.mu.RLock()
		stateVersion, stateSeq := member.fsm.state.ClusterVersion, member.fsm.state.StateSeq
		member.fsm.mu.RUnlock()
		if stateVersion != 2 || member.ClusterVersion() != 1 {
			return // the leader's own replay, or not the member's window
		}
		window.Do(func() {
			hello := StateRange{Min: 2, Max: 3, Writes: 2}.Stamp(transport.Handshake{
				NodeID: "n1", Channel: transport.HandshakeChannelRaft, StateSeq: uint64(stateSeq)})
			windowRefusal = member.checkStateRange(hello)
			windowReached.Store(true)
		})
	})
	defer restore()

	ahead := ru2Reopen(t, leaderDir, "n1", leaderAddr, StateRange{Min: 2, Max: 3, Writes: 3}, true)
	deadline := time.Now().Add(10 * time.Second)
	for member.ClusterVersion() != 2 {
		if time.Now().After(deadline) {
			refused, _ := ru2Refused(member, "n1")
			t.Fatalf("the lagging member stayed at version %d (range %+v) under a leader at %d (range %+v); the member refused %+v",
				member.ClusterVersion(), member.Range(), ahead.ClusterVersion(), ahead.Range(), refused)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !windowReached.Load() {
		t.Fatal("SCENARIO NOT REACHED: the member never stood between applying version 2 and publishing it")
	}
	if windowRefusal != nil {
		t.Errorf("caught up to the leader's version and state_seq but not yet published, the member refused the leader: %v", windowRefusal)
	}
	if row, refused := ru2Refused(member, "n1"); refused {
		t.Errorf("the member refused the leader: %+v", row)
	}
	if row, refused := ru2Refused(ahead, "n2"); refused {
		t.Errorf("the leader refused the member: %+v", row)
	}
}

// TestAfterTheVersionMovesAThisReleaseNodeIsRefusedAtConnection (spec 6.1, tests C6 and C9; the
// other half of R1): a member joined at version 1 on a build that runs 1 to 2 and stopped; the
// cluster moved to 2, and the leader now writes 2. The member comes back on a build that runs 1
// only. It must refuse the leader at the connection (the leader writes 2, above what it runs), never
// apply the move to 2, and not stop on it. Against: a leader that keeps writing its declared Writes 1 after the move (this build admits
// it, applies the SET_CLUSTER_VERSION it cannot run and stops), and an acceptor that skips its own
// half for any peer.
func TestAfterTheVersionMovesAThisReleaseNodeIsRefusedAtConnection(t *testing.T) {
	leader := cvReopened(t, t.TempDir(), 2, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 2, Writes: 1} })
	dir, addr := ru2Joined(t, leader, *cvRange(1, 2), false)
	if err := cvFinalize(leader, 1, 2); err != nil {
		t.Fatalf("the cluster moving to 2 while n2 is down: %v", err)
	}
	if got := leader.Range().Writes; got != 2 {
		t.Errorf("after the move to 2 the leader writes %d, want 2", got)
	}
	older := ru2Reopen(t, dir, "n2", addr, StateRange{Min: 1, Max: 1, Writes: 1}, false)
	deadline := time.Now().Add(5 * time.Second)
	var row RefusedPeer
	var refused bool
	for row, refused = ru2Refused(older, "n1"); !refused && time.Now().Before(deadline); row, refused = ru2Refused(older, "n1") {
		time.Sleep(20 * time.Millisecond)
	}
	if !refused || row.Range.Writes != 2 {
		t.Errorf("the node that runs version 1 only did not refuse the leader writing 2: refused %v, row %+v", refused, row)
	}
	if older.IsDiverged() || older.ClusterVersion() == 2 {
		t.Errorf("the node that runs version 1 only reached the move to 2 (diverged %v, version %d): it must be refused before it sees it",
			older.IsDiverged(), older.ClusterVersion())
	}
}

// TestAHandshakeFromANodeMoreThanOneReleaseNewerIsToldBothWaysOut (spec 7.6, the acceptor's text):
// a node on the next release at version 7 refuses a peer whose oldest version is above 7 with a text
// that says why and names the two fixes, one release at a time; with two releases between them the
// same text holds. Against: today's "newer than this cluster" branch, which ends "or upgrade every
// member to its build first", a build the cluster cannot reach in one step.
func TestAHandshakeFromANodeMoreThanOneReleaseNewerIsToldBothWaysOut(t *testing.T) {
	own := StateRange{Min: 7, Max: 8, Writes: 7}
	for _, peer := range []StateRange{{Min: 8, Max: 9, Writes: 8}, {Min: 8, Max: 10, Writes: 8}} {
		want := "refused raft connection from node \"n4\": it speaks state versions " +
			map[uint8]string{9: "8-9", 10: "8-10"}[peer.Max] + " (writes 8), and its oldest version, 8, is above this cluster's version 7: " +
			"it is more than one release newer, and a cluster moves one release at a time. " +
			"Upgrade every member to the next release and finalize the cluster ('status upgrade', 'finalize to <n>'), one release at a time, until it runs version 8, " +
			"or start n4 on a build whose state_range includes 7. hoarddb-server -v prints state_range on each."
		if got := StateRangeRefusal("raft", "n4", own, peer); got != want {
			t.Errorf("own %+v, peer %+v: the text is\n%s\nwant\n%s", own, peer, got, want)
		}
	}
}

// TestNoRangeRefusalAdvisesUpgradingEveryMemberToTheNewerBuild: a cluster moves one release at a
// time, so no acceptor text may tell the operator to bring every member to a peer's newer build,
// which is a skip when the peer is more than one release ahead. Against: today's "newer than this
// cluster" branch of StateRangeRefusal.
func TestNoRangeRefusalAdvisesUpgradingEveryMemberToTheNewerBuild(t *testing.T) {
	ranges := []StateRange{{}, {Min: 7, Max: 7, Writes: 7}, {Min: 7, Max: 8, Writes: 7}, {Min: 7, Max: 8, Writes: 8},
		{Min: 8, Max: 9, Writes: 8}, {Min: 8, Max: 9, Writes: 9}, {Min: 9, Max: 10, Writes: 9}}
	for _, own := range ranges[1:] {
		for _, peer := range ranges {
			if own.Overlaps(peer) {
				continue
			}
			if text := StateRangeRefusal("raft", "n4", own, peer); strings.Contains(text, "upgrade every member to its build") {
				t.Errorf("own %+v refusing %+v advises a skip:\n%s", own, peer, text)
			}
		}
	}
}
