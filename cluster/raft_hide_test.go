package cluster

import (
	"errors"
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// hideStorage stands in for a build that predates the storage field.
func hideStorage(field string) bool { return field == "storage" }

// storageBody is a CREATE_DATABASE body for a build that reads storage.
func storageBody(name string, id int64) []byte {
	return fsmDoc(fsmStr("name", name), fsmI64("id", id), fsmI32("rf", 1), fsmI64("schema_version", 1), fsmStr("storage", "memory"))
}

// joinSecondHiding is joinSecond with the new node's FSM standing in for an older build from its
// first entry (hideField is set before the node can see one).
func joinSecondHiding(t *testing.T, leader *Raft, hide func(string) bool) *Raft {
	t.Helper()
	cfg := quickRaft(t, t.TempDir(), "n2")
	cfg.Bootstrap = false
	second := openOrFail(t, cfg)
	second.fsm.hideField = hide
	if _, err := leader.Join(JoinRequest{
		Member:     Member{ID: "n2", PublicKey: trustPublic("n2"), Incarnation: 1, DataAddr: cfg.Listener.Addr().String()},
		RaftAddr:   cfg.Listener.Addr().String(),
		PlacingSet: make([]byte, 1024),
	}); err != nil {
		t.Fatalf("join: %v", err)
	}
	return second
}

func waitDiverged(t *testing.T, r *Raft) Divergence {
	t.Helper()
	// The wait polls, so it returns as soon as the entry is applied. It is long because the
	// gate runs the other packages beside this one (BUG-1261), and the state is printed so
	// that a node that really is stuck can be told from a slow one.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if d, ok := r.Divergence(); ok {
			return d
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("the node's Raft state: %v", r.raft.Stats())
	t.Fatal("the node never recorded a divergence")
	return Divergence{}
}

// TestAFollowerThatRefusesACommittedCommandFailsStopAtOnce is BUG-0781's test: a follower whose
// build does not read storage (the hide hook), a leader that proposes CREATE_DATABASE with
// storage: memory. The refused entry itself records the divergence (no second command), with
// the reworded refusal as its reason; the follower's state is frozen and the leader's is not.
// (The exit on Raft.Diverged() is tested apart.) Before the fix: STATE_MOVED forever, no
// record. Break: do not record the divergence in Apply.
func TestAFollowerThatRefusesACommittedCommandFailsStopAtOnce(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	follower := joinSecondHiding(t, leader, hideStorage)
	frozen := leader.State().StateSeq

	res, err := leader.Propose(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(frozen), Body: storageBody("cache", 1)})
	if err != nil {
		t.Fatalf("the leader refused its own command: %v", err)
	}
	got := waitDiverged(t, follower)
	if got.Kind != CommandCreateDatabase || got.StateSeq != frozen || got.BaseSeq != uint64(frozen) {
		t.Fatalf("the record is %+v, want the create at stamp and state %d", got, frozen)
	}
	for _, want := range []string{`field "storage"`, "does not read", "do not remove the field"} {
		if !strings.Contains(got.Reason, want) {
			t.Errorf("the reason %q lacks %q", got.Reason, want)
		}
	}
	if strings.Contains(got.Reason, ": remove it") {
		t.Errorf("the reason tells the operator to remove the field: %q", got.Reason)
	}
	if follower.StateSeq() != frozen {
		t.Errorf("the follower's state moved to %d, want it frozen at %d", follower.StateSeq(), frozen)
	}
	if leader.IsDiverged() || leader.StateSeq() != res.StateSeq {
		t.Errorf("the healthy leader diverged=%v at %d, want applied at %d", leader.IsDiverged(), leader.StateSeq(), res.StateSeq)
	}
}

// TestADivergedNodeElectedLeaderProposesNothingAndNoHealthyNodeExits: the node that recorded a
// divergence is made leader and asked to propose; every proposal is refused with text 4, nothing
// is appended and the healthy node records no divergence. (The relay and applyAsLeader paths are
// covered in cluster/wire by TestADivergedNodeProposesNothingOnAnyPath.) Break: remove the
// diverged refusal in DryRun.
func TestADivergedNodeElectedLeaderProposesNothingAndNoHealthyNodeExits(t *testing.T) {
	// The seat is the dialable address, so the diverged node can ask the healthy one for a vote.
	cfg0 := quickRaft(t, t.TempDir(), "n1")
	cfg0.DataAddr = cfg0.Listener.Addr().String()
	healthy := openOrFail(t, cfg0)
	diverging := joinSecondHiding(t, healthy, hideStorage)
	if _, err := healthy.Promote("n2"); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if _, err := healthy.Propose(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(healthy.State().StateSeq), Body: storageBody("cache", 1)}); err != nil {
		t.Fatal(err)
	}
	waitDiverged(t, diverging)
	// The library answers "leadership transfer timeout" when the hand-over finishes just after its
	// election-scaled window (the 50 ms of quickRaft, missed on a loaded host or under -race): the
	// diverged node then wins anyway and the healthy node steps down, so the next ask answers "node
	// is not the leader". That is the transfer having worked, not failed (BUG-0820). The test asks
	// again only while the healthy node still leads, treats a timeout, an in-progress transfer and a
	// lost leadership as "look again", and fails at once on any other refusal. The contract it
	// asserts is unchanged: the diverged node becomes leader through a real transfer.
	transferDeadline := time.Now().Add(20 * time.Second)
	for !diverging.IsLeader() {
		if time.Now().After(transferDeadline) {
			t.Fatal("the diverged node was not handed leadership in 20 s")
		}
		if healthy.IsLeader() {
			err := healthy.raft.LeadershipTransferToServer(hraft.ServerID("n2"), hraft.ServerAddress(diverging.cfg.Listener.Addr().String())).Error()
			if err != nil && !errors.Is(err, hraft.ErrLeadershipTransferInProgress) && !errors.Is(err, hraft.ErrNotLeader) && !strings.Contains(err.Error(), "timeout") {
				t.Fatalf("transfer leadership to the diverged node: %v", err)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !diverging.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !diverging.IsLeader() {
		t.Fatal("the diverged node was not elected")
	}
	// A node that wins an election appends the library's own no-op entry a moment after it reports
	// itself leader (seen under -race: "log 9 to 10" with no proposal). That entry is not a
	// proposal, so the baseline is taken once it is in the log; every later append is the node's.
	waitLeaderNoop(t, diverging)
	before := lastLogIndex(t, diverging)
	_, err := diverging.Propose(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(diverging.State().StateSeq), Body: fsmCreateDatabaseBody("fine", 2, 1)})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != CodeUnavailable || !strings.Contains(err.Error(), "Send the command to another member") {
		t.Fatalf("a diverged leader answered %v, want text 4", err)
	}
	if got := lastLogIndex(t, diverging); got != before {
		t.Fatalf("the diverged leader appended: log %d to %d", before, got)
	}
	if healthy.IsDiverged() {
		t.Fatal("a healthy node recorded a divergence")
	}
}

// waitLeaderNoop waits until the last entry of r's log is the library's no-op, which a new leader
// appends to commit its term, so a test can tell that entry from one the node proposed.
func waitLeaderNoop(t *testing.T, r *Raft) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		last := lastLogIndex(t, r)
		var entry hraft.Log
		if err := r.store.GetLog(last, &entry); err == nil && entry.Type == hraft.LogNoop {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the elected node never appended its leader no-op")
}

// TestAnyRefusalExceptStateMovedIsATrigger covers the refusals the hide hook and the value
// domains add to TestEveryRefusalButStateMovedSetsTheFlag: an unread field, a storage word, a
// member-state word and a setting key this build does not accept each set the flag when
// committed, and STATE_MOVED does not. Break: exempt INVALID_ARGUMENT from the classification.
func TestAnyRefusalExceptStateMovedIsATrigger(t *testing.T) {
	seq := func(f *clusterFSM) uint64 { return uint64(f.state.StateSeq) }
	cases := []struct {
		name string
		hide func(string) bool
		cmd  func(f *clusterFSM) Command
		want bool
	}{
		{"an unread field", hideStorage, func(f *clusterFSM) Command {
			return Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: seq(f), Body: storageBody("x", f.state.NextDatabaseID)}
		}, true},
		{"a storage word", nil, func(f *clusterFSM) Command {
			return Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: seq(f), Body: fsmDoc(fsmStr("name", "x"), fsmI64("id", f.state.NextDatabaseID), fsmI32("rf", 1), fsmI64("schema_version", 1), fsmStr("storage", "ram"))}
		}, true},
		{"a member-state word", nil, func(f *clusterFSM) Command {
			return Command{Version: CommandVersion, Kind: CommandSetMemberState, BaseSeq: seq(f), Body: fsmSetMemberStateBody("n2", "sideways")}
		}, true},
		{"a setting key", nil, func(f *clusterFSM) Command {
			return Command{Version: CommandVersion, Kind: CommandSetSetting, BaseSeq: seq(f), Body: fsmDoc(fsmStr("key", "no_such_setting"), fsmBool("value", true))}
		}, true},
		{"STATE_MOVED", nil, func(f *clusterFSM) Command {
			return Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: seq(f) - 1, Body: fsmCreateDatabaseBody("x", f.state.NextDatabaseID, 1)}
		}, false},
	}
	for _, tc := range cases {
		f := divergedFSM(t)
		f.hideField = tc.hide
		out := f.Apply(divergedEntry(20, divergedRaw(t, tc.cmd(f)))).(applyOutcome)
		if (f.diverged.Load() != nil) != tc.want {
			t.Errorf("%s (outcome error %v): flag set = %v, want %v", tc.name, out.err, f.diverged.Load() != nil, tc.want)
		}
	}
}

// TestALogWrittenBeforeTheDryRunFlagsTheNodeOnReplay: a log holding a committed CONFLICT (a
// restamped stale CREATE_DATABASE id, as builds before the dry run commit) flags the node when
// it is replayed after a restart. Break: classify CONFLICT as harmless.
func TestALogWrittenBeforeTheDryRunFlagsTheNodeOnReplay(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	createDatabase(t, first, "app", 1)
	conflict := divergedRaw(t, Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(first.State().StateSeq), Body: fsmCreateDatabaseBody("app", 2, 1)})
	if err := first.AppendWithoutDryRun(conflict); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := openOrFail(t, quickRaft(t, dir, "n1"))
	got := waitDiverged(t, second)
	if got.Kind != CommandCreateDatabase {
		t.Fatalf("the record is %+v, want the refused create", got)
	}
	if second.LogApplied() {
		t.Fatal("a node that replayed a committed refusal reports its log applied")
	}
}

// TestARefusedLastEntryFlagsAMemberOnReplay: the refused entry is the last one in the log,
// with nothing stamped above it, so the BaseSeq comparison cannot see it and only the refusal
// does. Break: fire only on BaseSeq above StateSeq, as rev 2 and rev 3 did.
func TestARefusedLastEntryFlagsAMemberOnReplay(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	createDatabase(t, first, "app", 1)
	if err := first.AppendWithoutDryRun(divergedRaw(t, Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(first.State().StateSeq), Body: unreadFieldBody("x", 2)})); err != nil {
		t.Fatal(err)
	}
	last := lastLogIndex(t, first)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := openOrFail(t, quickRaft(t, dir, "n1"))
	got := waitDiverged(t, second)
	if got.Index != last {
		t.Fatalf("the record names index %d, want the last entry, %d", got.Index, last)
	}
	if second.LogApplied() {
		t.Fatal("LogApplied is true on a node whose last entry was refused")
	}
}
