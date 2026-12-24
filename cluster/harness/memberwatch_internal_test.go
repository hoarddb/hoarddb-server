package harness

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestADegradedAckIsExcusedWhenItsOwnerIsCommittedDownWithoutAKill: BUG-1001. n1 answers
// applied_degraded with 1 of 2 copies and is then committed down by the failure detector while
// its process runs; the pair opens on the other copy without it (the ring's rule for a member
// committed down), so the loss set must excuse the write though the schedule never killed n1.
// [BREAK: lossSet excuses nothing without a kill]
func TestADegradedAckIsExcusedWhenItsOwnerIsCommittedDownWithoutAKill(t *testing.T) {
	at := time.Now()
	watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 6, At: at.Add(300 * time.Millisecond)}}}
	r := &runner{watch: watch, s: Schedule{Profile: P1}}
	acks := []Ack{
		{ID: "held-by-n1", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1", At: at},
		{ID: "held-by-n2", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n2", At: at},
		{ID: "after-the-return", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1", At: at.Add(2 * time.Second)},
		{ID: "two-copies", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, Via: "n1", ServedBy: "n1", At: at},
		{ID: "bug-0918", Outcome: machine.OutcomeApplied, Copies: 0, RF: 2, Via: "n1", ServedBy: "n1", At: at},
	}
	lost := r.lossSet(acks)
	if _, excused := lost["held-by-n1"]; !excused {
		t.Errorf("an applied_degraded ack with 1 of 2 copies whose owner was committed down afterwards was not excused: %v", lost)
	}
	for _, id := range []string{"held-by-n2", "after-the-return", "two-copies", "bug-0918"} {
		if reason, excused := lost[id]; excused {
			t.Errorf("%s was excused: %s", id, reason)
		}
	}
	if got := watch.LostWithADownOwner(acks, P1, scheduleSettle); len(got) != 1 || got["held-by-n1"] == "" {
		t.Errorf("LostWithADownOwner excused %v, want held-by-n1 alone", got)
	}
}

// TestAnAckInsideTheLeaseOfADownCommitIsExcused: a member's lease outlives the commit that
// takes it down by up to the stop bound, and the new owner waits that long before it opens, so
// an ack the member gives inside that time is lost the same way. One past the bound is not.
func TestAnAckInsideTheLeaseOfADownCommitIsExcused(t *testing.T) {
	downAt := time.Now()
	watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 4, At: downAt}}}
	inside := Ack{ID: "inside", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, ServedBy: "n1", At: downAt.Add(P1.StopBound() - time.Millisecond)}
	past := Ack{ID: "past", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, ServedBy: "n1", At: downAt.Add(P1.StopBound() + time.Millisecond)}
	if _, excused := watch.lostWithADownOwner(inside, P1, scheduleSettle); !excused {
		t.Errorf("an ack %s before the lease bound of the down commit was not excused", time.Millisecond)
	}
	if reason, excused := watch.lostWithADownOwner(past, P1, scheduleSettle); excused {
		t.Errorf("an ack past the lease bound of the down commit was excused: %s", reason)
	}
}

// TestADownCommitAfterTheCopyCouldCatchUpExcusesNothing: a short ack is on its owner alone only
// until its copy has caught up, which the harness gives one settle of a whole cluster. An owner
// committed down after every member was active for that long since the ack cannot take the
// write with it; one committed down sooner, or after a wait that another member's down broke
// into shorter stretches, can. [BREAK: lostWithADownOwner has no upper bound]
func TestADownCommitAfterTheCopyCouldCatchUpExcusesNothing(t *testing.T) {
	const repair = 10 * time.Second
	at := time.Now()
	ack := Ack{ID: "short", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, ServedBy: "n1", At: at}
	cases := []struct {
		name    string
		downAt  time.Duration
		parted  []timeSpan
		excused bool
	}{
		{name: "down one second after the ack", downAt: time.Second, excused: true},
		{name: "down just inside the repair time", downAt: repair - time.Millisecond, excused: true},
		{name: "down after a whole repair time", downAt: repair + time.Second, excused: false},
		{name: "the copy was down for the middle of the wait", downAt: 15 * time.Second,
			parted: []timeSpan{{start: at.Add(6 * time.Second), end: at.Add(9 * time.Second)}}, excused: true},
		{name: "the copy was down when the ack came and returned at once", downAt: 15 * time.Second,
			parted: []timeSpan{{start: at.Add(-time.Second), end: at.Add(time.Second)}}, excused: false},
		{name: "a member went down only after the commit", downAt: 15 * time.Second,
			parted: []timeSpan{{start: at.Add(20 * time.Second), end: at.Add(25 * time.Second)}}, excused: false},
		{name: "a member is still down at the commit", downAt: 30 * time.Second,
			parted: []timeSpan{{start: at.Add(2 * time.Second)}}, excused: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			downAt := at.Add(tc.downAt)
			// The orderer is then declared dead, so the ring's wait for it keeps nothing and the repair
			// bound alone decides.
			spells := []memberSpell{{epoch: 9, at: downAt, state: cluster.MemberDown}, {epoch: 10, at: downAt.Add(time.Second), state: cluster.MemberDead}}
			watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 9, At: downAt}}, parted: tc.parted, spells: map[string][]memberSpell{"n1": spells}}
			reason, excused := watch.lostWithADownOwner(ack, P1, repair)
			if excused != tc.excused {
				t.Errorf("excused %v (%s), want %v", excused, reason, tc.excused)
			}
		})
	}
}

// TestTheMemberWatchRecordsWhenAMemberIsNotActive: the stretches the repair bound reads are
// opened by the first state that shows a member not active and closed by the first that shows
// every member active again. [BREAK: observe never closes a stretch]
func TestTheMemberWatchRecordsWhenAMemberIsNotActive(t *testing.T) {
	active, down := cluster.MemberActive, cluster.MemberDown
	w := &MemberWatch{}
	start := time.Now()
	w.observe([]cluster.ClusterState{watchState(10, 3, active, active, active)}, start)
	w.observe([]cluster.ClusterState{watchState(11, 4, active, down, active)}, start.Add(time.Second))
	w.observe([]cluster.ClusterState{watchState(12, 5, down, down, active)}, start.Add(2*time.Second))
	w.observe([]cluster.ClusterState{watchState(13, 6, active, active, active)}, start.Add(3*time.Second))
	w.observe([]cluster.ClusterState{watchState(14, 7, active, active, down)}, start.Add(4*time.Second))
	want := []timeSpan{{start: start.Add(time.Second), end: start.Add(3 * time.Second)}, {start: start.Add(4 * time.Second)}}
	if !slices.Equal(w.parted, want) {
		t.Errorf("the watch recorded the stretches %v, want %v", w.parted, want)
	}
}

func watchState(seq, epoch int64, states ...cluster.MemberState) cluster.ClusterState {
	state := cluster.ClusterState{StateSeq: seq, Epoch: epoch}
	for i, memberState := range states {
		state.Members = append(state.Members, cluster.Member{ID: nodeName(i), State: memberState})
	}
	return state
}

// TestTheMemberWatchRecordsEachDownOnceAndNamesAnEpochItNeverRead: the watch records a member
// when a newer state shows it down and the one before did not, whatever order one poll's nodes
// are read in; a member already down at the baseline is not recorded; and an epoch no poll read
// is named, never guessed at. [BREAK: observe compares against the baseline only]
func TestTheMemberWatchRecordsEachDownOnceAndNamesAnEpochItNeverRead(t *testing.T) {
	active, down := cluster.MemberActive, cluster.MemberDown
	w := &MemberWatch{}
	now := time.Now()
	w.observe([]cluster.ClusterState{watchState(10, 3, active, active, down)}, now)
	// One poll reads a node that is ahead before one that is behind.
	w.observe([]cluster.ClusterState{watchState(13, 5, active, active, active), watchState(12, 4, down, active, down)}, now.Add(time.Millisecond))
	w.observe([]cluster.ClusterState{watchState(13, 5, active, active, active)}, now.Add(2*time.Millisecond))
	w.observe([]cluster.ClusterState{watchState(16, 8, active, down, active)}, now.Add(3*time.Millisecond))
	var got []string
	for _, d := range w.Downs() {
		got = append(got, d.Node)
	}
	if want := []string{"n1", "n2"}; !slices.Equal(got, want) {
		t.Errorf("the watch recorded %v, want %v (n3 was down at the baseline)", got, want)
	}
	if missed, want := w.MissedEpochs(), []int64{6, 7}; !slices.Equal(missed, want) {
		t.Errorf("the watch named the unread epochs %v, want %v", missed, want)
	}
}

// TestADrainedStopExcusesNothing: an owner that stopped cleanly and drained left its tail on every copy,
// so an acknowledgement it gave before the stop returned is not excused by the down commit that
// followed: if it is lost, the drain lied. A stop that did not drain keeps the old excuse.
func TestADrainedStopExcusesNothing(t *testing.T) {
	at := time.Now()
	ack := Ack{ID: "held-by-n1", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1", At: at}
	for name, tc := range map[string]struct {
		drained bool
		excused bool
	}{
		"a drained stop":      {drained: true, excused: false},
		"a stop that gave up": {drained: false, excused: true},
	} {
		t.Run(name, func(t *testing.T) {
			watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 6, At: at.Add(2 * time.Second)}}}
			watch.NoteStop("n1", at.Add(time.Second), tc.drained)
			reason, excused := watch.lostWithADownOwner(ack, P1, scheduleSettle)
			if excused != tc.excused {
				t.Errorf("after a stop with drained=%v the ack was excused=%v (%q), want %v", tc.drained, excused, reason, tc.excused)
			}
		})
	}
	later := ack
	later.ID, later.At = "after-the-stop", at.Add(1500*time.Millisecond)
	watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 6, At: at.Add(2 * time.Second)}}}
	watch.NoteStop("n1", at.Add(time.Second), true)
	if _, excused := watch.lostWithADownOwner(later, P1, scheduleSettle); !excused {
		t.Error("an ack given after the drained stop returned lost its excuse: the drain made no promise about it")
	}
}

// TestTheLossRuleExcusesOnlyWhatTheWaitCouldNotKeep: A pair whose orderer went down while its other
// copy was away waits for the orderer for up to dead_ms, so a short acknowledgement is lost only
// when every member was active up to the down commit (the contract's straggler), when the orderer
// was then given up, or when it stayed away for dead_ms. [BREAK: lostWithADownOwner excuses every
// short acknowledgement whose orderer went down]
func TestTheLossRuleExcusesOnlyWhatTheWaitCouldNotKeep(t *testing.T) {
	const (
		active, down, dead = cluster.MemberActive, cluster.MemberDown, cluster.MemberDead
		joining, removed   = cluster.MemberJoining, cluster.MemberRemoved
	)
	// commit is one committed change: the state n1 (the orderer) and n2 (its copy) are in from at on.
	type commit struct {
		at             time.Duration
		orderer, other cluster.MemberState
		incarnation    int64
	}
	deadAfter := time.Duration(P1["dead_ms"]) * time.Millisecond
	brief := P1.StopBound() - 10*time.Millisecond
	const downAt = time.Second
	// The acknowledgement is at 0. The copy is away from before it, unless the arm says otherwise.
	away := commit{at: -time.Second, orderer: active, other: down}
	cases := []struct {
		name    string
		commits []commit
		ackAt   time.Duration
		end     time.Duration
		excused bool
	}{
		{name: "every member active up to the down commit", end: 10 * time.Second, excused: true, commits: []commit{
			{at: downAt, orderer: down, other: active}, {at: downAt + time.Second, orderer: active, other: active}}},
		{name: "then declared dead", end: 2 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + 500*time.Millisecond, orderer: dead, other: active}}},
		{name: "then replaced", end: 2 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + 500*time.Millisecond, orderer: joining, other: active, incarnation: 2}}},
		{name: "then removed", end: 2 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + 500*time.Millisecond, orderer: removed, other: active}}},
		{name: "then replaced and active in one poll", end: 2 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + 500*time.Millisecond, orderer: active, other: active, incarnation: 2}}},
		{name: "then back after dead_ms", end: 10 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + deadAfter, orderer: active, other: active}}},
		{name: "then down for dead_ms to the end", end: downAt + deadAfter, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active}}},
		{name: "then back too briefly to answer, for dead_ms", end: 10 * time.Second, excused: true, commits: []commit{
			away, {at: downAt, orderer: down, other: active},
			{at: downAt + time.Second, orderer: active, other: active}, {at: downAt + time.Second + brief, orderer: down, other: active},
			{at: downAt + 2*time.Second, orderer: active, other: active}, {at: downAt + 2*time.Second + brief, orderer: down, other: active},
			{at: downAt + deadAfter, orderer: active, other: active}}},

		{name: "down, then back inside dead_ms", end: 10 * time.Second, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + deadAfter - 100*time.Millisecond, orderer: active, other: active}}},
		{name: "the copy went down after the ack, the orderer back inside dead_ms", end: 10 * time.Second, commits: []commit{
			{at: 500 * time.Millisecond, orderer: active, other: down}, {at: 700 * time.Millisecond, orderer: active, other: active},
			{at: downAt, orderer: down, other: active}, {at: downAt + time.Second, orderer: active, other: active}}},
		{name: "acked inside the lease after the down commit, back inside dead_ms", ackAt: downAt + 100*time.Millisecond, end: 10 * time.Second, commits: []commit{
			away, {at: downAt, orderer: down, other: down}, {at: downAt + time.Second, orderer: active, other: active}}},
		{name: "down twice, each time back inside dead_ms", end: 10 * time.Second, commits: []commit{
			away, {at: downAt, orderer: down, other: active}, {at: downAt + 2*time.Second, orderer: active, other: active},
			{at: downAt + 3*time.Second, orderer: down, other: active}, {at: downAt + 5*time.Second, orderer: active, other: active}}},
		{name: "back too briefly to answer once, then back inside dead_ms", end: 10 * time.Second, commits: []commit{
			away, {at: downAt, orderer: down, other: active},
			{at: downAt + time.Second, orderer: active, other: active}, {at: downAt + time.Second + brief, orderer: down, other: active},
			{at: downAt + 2*time.Second, orderer: active, other: active}}},
		{name: "still down at the end, before dead_ms", end: downAt + deadAfter - 100*time.Millisecond, commits: []commit{
			away, {at: downAt, orderer: down, other: active}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			w := &MemberWatch{}
			state := watchState(10, 3, active, active, active)
			state.Members[0].Incarnation = 1
			w.observe([]cluster.ClusterState{state}, start.Add(-2*time.Second))
			for i, change := range tc.commits {
				state = watchState(int64(11+i), int64(4+i), change.orderer, change.other, active)
				state.Members[0].Incarnation = max(change.incarnation, 1)
				w.observe([]cluster.ClusterState{state}, start.Add(change.at))
			}
			w.observe([]cluster.ClusterState{state}, start.Add(tc.end))
			r := &runner{watch: w, s: Schedule{Profile: P1}}
			lost := r.lossSet([]Ack{{ID: "short", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1", At: start.Add(tc.ackAt)}})
			if reason, excused := lost["short"]; excused != tc.excused {
				t.Errorf("excused %v (%s), want %v", excused, reason, tc.excused)
			}
		})
	}
}

// TestTheLossRuleCountsTheMinuteARestartChargesAWait: a node that restarts while it waits charges that
// wait a minute, so with a dead_ms of 3 s it opens the pair at once, by design. With the default
// dead_ms one restart leaves nine minutes and excuses nothing.
// [BREAK: waitCouldNotKeep ignores the restarts]
func TestTheLossRuleCountsTheMinuteARestartChargesAWait(t *testing.T) {
	const active, down = cluster.MemberActive, cluster.MemberDown
	// The copy is away at the acknowledgement (0), the orderer n1 goes down at 1 s and is back at 3 s.
	const downAt, backAt = time.Second, 3 * time.Second
	type restart struct {
		node             string
		stopped, upAgain time.Duration
	}
	during := restart{node: "n2", stopped: downAt + 500*time.Millisecond, upAgain: downAt + time.Second}
	cases := []struct {
		name     string
		profile  Profile
		restarts []restart
		excused  bool
	}{
		{name: "no restart", profile: P1},
		{name: "the waiting node restarts during the wait", profile: P1, restarts: []restart{during}, excused: true},
		{name: "it stopped before the wait began", profile: P1, restarts: []restart{{node: "n2", stopped: downAt - 100*time.Millisecond, upAgain: downAt + time.Second}}},
		{name: "it was up again only after the orderer was back", profile: P1, restarts: []restart{{node: "n2", stopped: downAt + time.Second, upAgain: backAt + 100*time.Millisecond}}},
		{name: "only the orderer restarted", profile: P1, restarts: []restart{{node: "n1", stopped: during.stopped, upAgain: during.upAgain}}},
		{name: "one restart at the default dead_ms", profile: P0, restarts: []restart{during}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			w := &MemberWatch{}
			seq := int64(10)
			commit := func(at time.Duration, orderer, other cluster.MemberState) {
				w.observe([]cluster.ClusterState{watchState(seq, seq-7, orderer, other, active)}, start.Add(at))
				seq++
			}
			commit(-time.Second, active, down)
			commit(downAt, down, active)
			commit(backAt, active, active)
			w.observe(nil, start.Add(10*time.Second))
			for _, r := range tc.restarts {
				w.noteProcesses(map[string]*wire.Node{r.node: {}}, start.Add(r.stopped))
				w.noteProcesses(map[string]*wire.Node{}, start.Add(r.stopped+time.Millisecond))
				w.noteProcesses(map[string]*wire.Node{r.node: {}}, start.Add(r.upAgain))
			}
			ack := Ack{ID: "short", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1", At: start}
			if reason, excused := w.lostWithADownOwner(ack, tc.profile, scheduleSettle); excused != tc.excused {
				t.Errorf("excused %v (%s), want %v", excused, reason, tc.excused)
			}
		})
	}
}
