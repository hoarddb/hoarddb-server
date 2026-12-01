package wire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

func memberIn(id string, state cluster.MemberState) cluster.Member {
	return cluster.Member{ID: id, State: state}
}

// TestReplacedMembersIsDownOrDeadBecomingJoining pins the trigger of the reverse-index repair: only a member
// that was down or dead and is now joining (replace-node) starts it, not a first join, a restart
// or an activation.
func TestReplacedMembersIsDownOrDeadBecomingJoining(t *testing.T) {
	state := func(members ...cluster.Member) cluster.ClusterState { return cluster.ClusterState{Members: members} }
	tests := []struct {
		name          string
		before, after cluster.ClusterState
		want          []string
	}{
		{"down then joining", state(memberIn("a", cluster.MemberActive), memberIn("b", cluster.MemberDown)), state(memberIn("a", cluster.MemberActive), memberIn("b", cluster.MemberJoining)), []string{"b"}},
		{"dead then joining", state(memberIn("b", cluster.MemberDead)), state(memberIn("b", cluster.MemberJoining)), []string{"b"}},
		{"a first join", state(memberIn("a", cluster.MemberActive)), state(memberIn("a", cluster.MemberActive), memberIn("b", cluster.MemberJoining)), nil},
		{"down then active", state(memberIn("b", cluster.MemberDown)), state(memberIn("b", cluster.MemberActive)), nil},
		{"joining then active", state(memberIn("b", cluster.MemberJoining)), state(memberIn("b", cluster.MemberActive)), nil},
		{"no earlier state", cluster.ClusterState{}, state(memberIn("b", cluster.MemberJoining)), nil},
	}
	for _, test := range tests {
		if got := replacedMembers(test.before, test.after); !slices.Equal(got, test.want) {
			t.Errorf("%s: replacedMembers = %v, want %v", test.name, got, test.want)
		}
	}
}

// TestHasRF1DatabaseOnlyForSingleCopyDatabases: at a higher factor a replace loses nothing, so it
// starts no repair.
func TestHasRF1DatabaseOnlyForSingleCopyDatabases(t *testing.T) {
	if hasRF1Database(cluster.ClusterState{Databases: []cluster.Database{{Name: "a", RF: 2}}}) {
		t.Error("an RF 2 database is reported as single-copy")
	}
	if !hasRF1Database(cluster.ClusterState{Databases: []cluster.Database{{Name: "a", RF: 2}, {Name: "b", RF: 1}}}) {
		t.Error("an RF 1 database is not reported")
	}
}

// TestBucketIndexLostTextNamesTheThingAndTheFix is rule 3 for BUG-0938: the refusal names the bucket id and
// database, the cause, and the exact commands, not "no such bucket".
func TestBucketIndexLostTextNamesTheThingAndTheFix(t *testing.T) {
	text := cluster.CodeUnavailable.Text(cluster.CondBucketIndexLost, map[string]string{"id": "42", "db": "app"})
	for _, want := range []string{"bucket id 42", `database "app"`, "is not declared", "was dropped", "app._buckets", "--accept-loss", "show buckets in app", "dump the database", "restore the dump"} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q: %s", want, text)
		}
	}
}

// fakeReverse is a ring of one reverse document and one declaration, with a record of the writes.
type fakeReverse struct {
	cached  map[uint64]string
	reverse map[uint64]string
	decls   map[string]machine.Declaration
	nameErr error
	removed []uint64
	// afterInsert runs after the insert, standing in for a drop that finishes then.
	afterInsert func()
	writes      []string
	insertedAs  string
}

func (f *fakeReverse) deps() reverseDeps {
	return reverseDeps{
		cachedName: func(_, id uint64) (string, bool) { name, ok := f.cached[id]; return name, ok },
		nameOf: func(_ context.Context, _, id uint64) (string, bool, error) {
			name, ok := f.reverse[id]
			return name, ok, f.nameErr
		},
		declaration: func(_ context.Context, _ uint64, name string) (machine.Declaration, bool, error) {
			decl, ok := f.decls[name]
			return decl, ok, nil
		},
		insert: func(_ context.Context, _ uint64, name string, id uint64, state string) error {
			f.writes = append(f.writes, name)
			f.insertedAs = state
			f.reverse[id] = name
			if f.afterInsert != nil {
				f.afterInsert()
			}
			return nil
		},
		remove: func(_ context.Context, _, id uint64) error {
			f.removed = append(f.removed, id)
			delete(f.reverse, id)
			return nil
		},
	}
}

func newFakeReverse() *fakeReverse {
	return &fakeReverse{cached: map[uint64]string{}, reverse: map[uint64]string{}, decls: map[string]machine.Declaration{}}
}

// TestEnsureReverseWarmCacheWritesTheConfirmedMapping: a stand-in that cached the declaration and
// finds no reverse document writes it, with the state of the declaration just read.
func TestEnsureReverseWarmCacheWritesTheConfirmedMapping(t *testing.T) {
	f := newFakeReverse()
	f.cached[7] = "users"
	f.decls["users"] = machine.Declaration{BucketID: 7, State: machine.StateDropping}
	outcome, err := ensureReverse(context.Background(), f.deps(), 1, 7)
	if err != nil || outcome != reverseRestored {
		t.Fatalf("ensureReverse = %v, %v; want restored", outcome, err)
	}
	if f.reverse[7] != "users" || f.insertedAs != machine.StateDropping {
		t.Errorf("wrote %q as %q, want users as the declaration's state", f.reverse[7], f.insertedAs)
	}
}

// TestEnsureReverseColdCacheWritesNothing: with no cached name there is nothing to confirm, so no
// mapping is written.
func TestEnsureReverseColdCacheWritesNothing(t *testing.T) {
	f := newFakeReverse()
	f.decls["users"] = machine.Declaration{BucketID: 7}
	outcome, err := ensureReverse(context.Background(), f.deps(), 1, 7)
	if err != nil || outcome != reverseNotCached || len(f.writes) != 0 {
		t.Fatalf("ensureReverse = %v, %v with %d writes; want not cached and none", outcome, err, len(f.writes))
	}
}

// TestEnsureReverseNeverWritesAMappingTheDeclarationDoesNotConfirm covers a cache that names a
// bucket whose declaration now holds another id, or none.
func TestEnsureReverseNeverWritesAMappingTheDeclarationDoesNotConfirm(t *testing.T) {
	for name, decls := range map[string]map[string]machine.Declaration{
		"another id": {"users": {BucketID: 9}},
		"none":       {},
	} {
		f := newFakeReverse()
		f.cached[7] = "users"
		f.decls = decls
		outcome, err := ensureReverse(context.Background(), f.deps(), 1, 7)
		if err != nil || outcome != reverseGone || len(f.writes) != 0 {
			t.Errorf("%s: ensureReverse = %v, %v with %d writes; want gone and none", name, outcome, err, len(f.writes))
		}
	}
}

// TestEnsureReverseLeavesAPresentDocumentAndReportsAFailedRead: an existing document is not
// rewritten, and a read that failed is an error, never a reason to write.
func TestEnsureReverseLeavesAPresentDocumentAndReportsAFailedRead(t *testing.T) {
	f := newFakeReverse()
	f.cached[7] = "users"
	f.reverse[7] = "users"
	if outcome, err := ensureReverse(context.Background(), f.deps(), 1, 7); err != nil || outcome != reversePresent || len(f.writes) != 0 {
		t.Errorf("present: %v, %v, %d writes", outcome, err, len(f.writes))
	}
	delete(f.reverse, 7)
	f.nameErr = errors.New("owner down")
	if _, err := ensureReverse(context.Background(), f.deps(), 1, 7); err == nil || len(f.writes) != 0 {
		t.Errorf("a failed read: err %v, %d writes; want an error and none", err, len(f.writes))
	}
}

// TestReverseSeenLimitsEachBucketIDToOneLookPerInterval, and is bounded.
func TestReverseSeenLimitsEachBucketIDToOneLookPerInterval(t *testing.T) {
	var seen reverseSeen
	now := time.Now()
	if !seen.claim(1, 7, now) || seen.claim(1, 7, now.Add(time.Second)) {
		t.Error("the first look must be due and the second inside the interval must not")
	}
	if !seen.claim(1, 7, now.Add(reverseEnsureTTL)) {
		t.Error("an id is due again after the interval")
	}
	for id := range uint64(reverseEnsureMax * 2) {
		seen.claim(2, id, now)
	}
	if len(seen.seen) > reverseEnsureMax {
		t.Errorf("%d ids remembered, bound is %d", len(seen.seen), reverseEnsureMax)
	}
}

// TestReverseRepairWantedAtABootInsideAReplace: the trigger that a restart loses is made again by the
// first state a node sees, when a member is joining, and by nothing else at a boot.
func TestReverseRepairWantedAtABootInsideAReplace(t *testing.T) {
	rf1 := []cluster.Database{{Name: "a", RF: 1}}
	rf2 := []cluster.Database{{Name: "a", RF: 2}}
	state := func(databases []cluster.Database, members ...cluster.Member) cluster.ClusterState {
		return cluster.ClusterState{Members: members, Databases: databases}
	}
	boot := cluster.ClusterState{}
	tests := []struct {
		name          string
		before, after cluster.ClusterState
		want          bool
	}{
		{"first state, a member joining, RF 1", boot, state(rf1, memberIn("a", cluster.MemberActive), memberIn("b", cluster.MemberJoining)), true},
		{"first state, nobody joining", boot, state(rf1, memberIn("a", cluster.MemberActive)), false},
		{"first state, a member joining, RF 2 only", boot, state(rf2, memberIn("b", cluster.MemberJoining)), false},
		{"a replace, RF 1", state(rf1, memberIn("b", cluster.MemberDown)), state(rf1, memberIn("b", cluster.MemberJoining)), true},
		{"a replace, RF 2 only", state(rf2, memberIn("b", cluster.MemberDown)), state(rf2, memberIn("b", cluster.MemberJoining)), false},
		{"a later state with a member still joining", state(rf1, memberIn("b", cluster.MemberJoining)), state(rf1, memberIn("b", cluster.MemberJoining)), false},
	}
	for _, test := range tests {
		if got := reverseRepairWanted(test.before, test.after); got != test.want {
			t.Errorf("%s: reverseRepairWanted = %v, want %v", test.name, got, test.want)
		}
	}
}

// TestRestoreEntryDeletesTheDocumentADropOutrunned: a drop that finishes between the read of the
// declaration and the insert leaves the new reverse document without a declaration; it is removed.
func TestRestoreEntryDeletesTheDocumentADropOutrunned(t *testing.T) {
	f := newFakeReverse()
	f.cached[7] = "users"
	f.decls["users"] = machine.Declaration{BucketID: 7}
	f.afterInsert = func() { delete(f.decls, "users") }
	outcome, err := ensureReverse(context.Background(), f.deps(), 1, 7)
	if err != nil || outcome != reverseGone {
		t.Fatalf("ensureReverse = %v, %v; want gone", outcome, err)
	}
	if !slices.Equal(f.removed, []uint64{7}) || len(f.reverse) != 0 {
		t.Errorf("removed %v, reverse %v; want the orphan removed", f.removed, f.reverse)
	}
}

// TestReadRefusalTextIsExactAndNeverNamesABucketAfterTheNumber pins the text of the by-id
// NOT_FOUND refusal as filled: the id in hex, the database by name, and the bucket placeholder
// left literal, not the id as a name.
func TestReadRefusalTextIsExactAndNeverNamesABucketAfterTheNumber(t *testing.T) {
	args := map[string]string{"db": "solo", "bucket": "11060036050668494253", "id": "11060036050668494253"}
	condition := bucketIDNotFound(args, 0x9999_aaaa_bbbb_cccc)
	got := cluster.CodeNotFound.Text(condition, args)
	want := `bucket id 9999aaaabbbbcccc of database "solo" is not declared: no entry in solo._buckets maps that id to a name, or the declaration it names is gone. Nothing was done. If the bucket was dropped, the id is stale and the request needs no action. If this follows a replace-node with --accept-loss, wait a minute and retry: each member that holds the bucket's declaration rebuilds a lost entry in the background. A bucket that 'show buckets in solo' does not list lost its declaration with that member, and its slot stays held: dump the database, create it again at the replication factor you want, and restore the dump`
	if got != want {
		t.Errorf("the filled text is\n%s\nwant\n%s", got, want)
	}
	if strings.Contains(got, "11060036050668494253") {
		t.Error("the decimal id is in the text")
	}
}

// TestEnsureWorkerEndsWithTheNodeAndNeverBlocksASender: the one worker works its queue, a full
// queue drops a job instead of blocking the catch-up that sent it, and cancelling the node ends a
// worker that is in the middle of a job. Under the race detector this also checks that nothing is
// started after the supervisor stopped waiting: the worker is the only goroutine, started once.
func TestEnsureWorkerEndsWithTheNodeAndNeverBlocksASender(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &supervisor{ensureJobs: make(chan ensureJob, 2)}
	inJob := make(chan struct{})
	s.ensureFn = func(jobCtx context.Context, _ ensureJob) {
		select {
		case inJob <- struct{}{}:
		default:
		}
		<-jobCtx.Done()
	}
	s.spawn(ctx, s.runEnsureWorker)
	s.ensureJobs <- ensureJob{dbID: 1}
	<-inJob
	for range 5 {
		select {
		case s.ensureJobs <- ensureJob{dbID: 1}:
		default:
		}
	}
	cancel()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker did not end with its context")
	}
}

// TestRequestReverseRepairRunsAgainForARequestMadeAsTheWorkerLeaves is the lost wakeup, forced: a
// request is made after the worker's last look at repairAgain and before it clears repairing.
// Without the look the worker leaves after the request saw repairing still set, and the request
// is lost; with it the pass runs again.
func TestRequestReverseRepairRunsAgainForARequestMadeAsTheWorkerLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &supervisor{n: &Node{cl: &clusterParts{ctx: ctx}}}
	var passes atomic.Int64
	secondPass := make(chan struct{})
	s.repairFn = func(context.Context) {
		if passes.Add(1) == 2 {
			close(secondPass)
		}
	}
	var once sync.Once
	s.beforeRepairExit = func() { once.Do(s.requestReverseRepair) }
	s.requestReverseRepair()
	select {
	case <-secondPass:
	case <-time.After(5 * time.Second):
		t.Fatalf("%d pass(es) ran: the request made as the worker left was lost", passes.Load())
	}
	cancel()
	s.wg.Wait()
}

// TestResolveFromPeersUsesTheFirstMemberThatKnowsTheIdAndConfirmsIt covers the read that releases a
// pair whose own record precedes its reverse document in the log.
func TestResolveFromPeersUsesTheFirstMemberThatKnowsTheIdAndConfirmsIt(t *testing.T) {
	members := []cluster.Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	boom := errors.New("member down")
	tests := []struct {
		name    string
		names   map[string]string
		errs    map[string]error
		decl    uint64
		wantErr error
		anyErr  bool
	}{
		{name: "the second member has it", names: map[string]string{"b": "users"}, decl: 7},
		{name: "a member that fails is skipped", names: map[string]string{"c": "users"}, errs: map[string]error{"a": boom}, decl: 7},
		{name: "nobody has it", wantErr: ErrReverseMissing},
		{name: "nobody answered", errs: map[string]error{"a": boom, "b": boom, "c": boom}, wantErr: boom},
		{name: "the declaration holds another id", names: map[string]string{"a": "users"}, decl: 9, anyErr: true},
	}
	for _, test := range tests {
		err := resolveFromPeers(context.Background(), members, 7, peerReverse{
			nameAt: func(_ context.Context, member cluster.Member) (string, bool, error) {
				name, ok := test.names[member.ID]
				return name, ok, test.errs[member.ID]
			},
			declaredID: func(context.Context, string) (uint64, error) { return test.decl, nil },
		})
		switch {
		case test.anyErr && err == nil:
			t.Errorf("%s: no error", test.name)
		case !test.anyErr && !errors.Is(err, test.wantErr) && (test.wantErr != nil || err != nil):
			t.Errorf("%s: err = %v, want %v", test.name, err, test.wantErr)
		}
	}
}

// TestResolveFromPeersAsksMembersTogetherSoAHungOneCannotSpendTheBudget: a member that never
// answers and sorts before the holder must not use the whole budget; the lookup still succeeds
// inside it, and every ask has ended when it returns.
func TestResolveFromPeersAsksMembersTogetherSoAHungOneCannotSpendTheBudget(t *testing.T) {
	members := []cluster.Member{{ID: "hung"}, {ID: "holder"}}
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	var active, started atomic.Int64
	began := time.Now()
	err := resolveFromPeers(ctx, members, 7, peerReverse{
		nameAt: func(askCtx context.Context, member cluster.Member) (string, bool, error) {
			started.Add(1)
			active.Add(1)
			defer active.Add(-1)
			if member.ID == "hung" {
				<-askCtx.Done()
				return "", false, askCtx.Err()
			}
			return "users", true, nil
		},
		declaredID: func(context.Context, string) (uint64, error) { return 7, nil },
	})
	if err != nil {
		t.Fatalf("resolveFromPeers = %v; the holder answered and must be used", err)
	}
	if elapsed := time.Since(began); elapsed > 300*time.Millisecond {
		t.Errorf("the lookup took %s: it waited for the hung member", elapsed)
	}
	if got := active.Load(); got != 0 {
		t.Errorf("%d ask(s) still running after the lookup returned", got)
	}
	if got := started.Load(); got != 2 {
		t.Errorf("%d asks started, want both members asked", got)
	}
}

// TestResolveFromPeersTakesTheFirstConfirmedAnswer: a member whose entry names a declaration with
// another id is passed over for one whose entry is confirmed.
func TestResolveFromPeersTakesTheFirstConfirmedAnswer(t *testing.T) {
	members := []cluster.Member{{ID: "stale"}, {ID: "good"}}
	err := resolveFromPeers(context.Background(), members, 7, peerReverse{
		nameAt: func(_ context.Context, member cluster.Member) (string, bool, error) {
			return member.ID, true, nil
		},
		declaredID: func(_ context.Context, name string) (uint64, error) {
			if name == "stale" {
				return 9, nil
			}
			return 7, nil
		},
	})
	if err != nil {
		t.Fatalf("resolveFromPeers = %v; the second member's entry is confirmed", err)
	}
}

// TestPeerStoreMembersSkipsTheOnesThatCannotAnswer: a down, dead or removed member and this node
// are not asked; active and joining members (a joiner holds seeded copies) are.
func TestPeerStoreMembersSkipsTheOnesThatCannotAnswer(t *testing.T) {
	state := cluster.ClusterState{Members: []cluster.Member{
		{ID: "self", State: cluster.MemberActive},
		{ID: "down", State: cluster.MemberDown},
		{ID: "dead", State: cluster.MemberDead},
		{ID: "gone", State: cluster.MemberRemoved},
		{ID: "joining", State: cluster.MemberJoining},
		{ID: "active", State: cluster.MemberActive},
	}}
	var got []string
	for _, member := range peerStoreMembers(state, "self") {
		got = append(got, member.ID)
	}
	if want := []string{"joining", "active"}; !slices.Equal(got, want) {
		t.Errorf("peerStoreMembers = %v, want %v", got, want)
	}
}
