package harness

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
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
	if got := watch.LostWithADownOwner(acks, P1.StopBound(), scheduleSettle); len(got) != 1 || got["held-by-n1"] == "" {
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
	if _, excused := watch.lostWithADownOwner(inside, P1.StopBound(), scheduleSettle); !excused {
		t.Errorf("an ack %s before the lease bound of the down commit was not excused", time.Millisecond)
	}
	if reason, excused := watch.lostWithADownOwner(past, P1.StopBound(), scheduleSettle); excused {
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
			watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 9, At: at.Add(tc.downAt)}}, parted: tc.parted}
			reason, excused := watch.lostWithADownOwner(ack, P1.StopBound(), repair)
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

// TestADrainedStopExcusesNothing (H10): an owner that stopped cleanly and drained left its tail on every
// copy, so an acknowledgement it gave before the stop returned is not excused by the down commit that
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
			reason, excused := watch.lostWithADownOwner(ack, P1.StopBound(), scheduleSettle)
			if excused != tc.excused {
				t.Errorf("after a stop with drained=%v the ack was excused=%v (%q), want %v", tc.drained, excused, reason, tc.excused)
			}
		})
	}
	later := ack
	later.ID, later.At = "after-the-stop", at.Add(1500*time.Millisecond)
	watch := &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 6, At: at.Add(2 * time.Second)}}}
	watch.NoteStop("n1", at.Add(time.Second), true)
	if _, excused := watch.lostWithADownOwner(later, P1.StopBound(), scheduleSettle); !excused {
		t.Error("an ack given after the drained stop returned lost its excuse: the drain made no promise about it")
	}
}
