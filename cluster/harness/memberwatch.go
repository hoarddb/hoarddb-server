package harness

// The member watch.
//
// A write acknowledged with fewer copies than its concern is held by the node that ordered it
// and by nobody else. The ring holds a pair for a silent old copy only until that copy is
// committed down: the pair then opens on what the other copies hold, and
// what only the down member held is not served again. That is so whether the
// member was killed, cut off or only slow, and the client was told: the applied_degraded text
// says the write "may be lost with [the owner] or on a failover".
//
// A loss set that excuses such a write only when the test itself killed the owner calls every
// other way a member is committed down a lost write (BUG-1001). The watch records each commit
// that moves a member to down, so the loss set is computed from what the cluster committed
// and not from which faults the test applied.

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// MemberDown is one commit that moved a member to down, as the watch saw it.
type MemberDown struct {
	Node  string
	Epoch uint64
	// At is when the watch first read the commit from a running node: at or after the commit,
	// later by at most one poll and the time that node took to apply it.
	At time.Time
}

// stopNote is a clean stop of node that returned at at, and whether its drain ended with every copy
// holding what the node had acknowledged.
type stopNote struct {
	node    string
	at      time.Time
	drained bool
}

// NoteStop records a clean stop. A drained stop leaves the node's tail on every copy, so the loss
// rule no longer excuses an acknowledgement the node gave before the stop returned.
func (w *MemberWatch) NoteStop(node string, at time.Time, drained bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stops = append(w.stops, stopNote{node: node, at: at, drained: drained})
}

// memberWatchEvery is the poll interval. A member that is committed down returns only after it
// has learned of the commit and asked the leader to activate it, a Raft round trip and a log
// sync, so a down state lasts several polls.
const memberWatchEvery = 2 * time.Millisecond

// MemberWatch records the commits that move a member to down while a test runs.
type MemberWatch struct {
	stop chan struct{}
	done chan struct{}

	mu       sync.Mutex
	baseline bool
	stateSeq int64
	epoch    int64
	states   map[string]cluster.MemberState
	downs    []MemberDown
	stops    []stopNote
	missed   []int64
	// parted are the times some member was not active, in order; the last one is open (its end
	// is the zero time) while a member still is not.
	parted []timeSpan
}

// timeSpan is a stretch of the run; a zero end means it has not ended.
type timeSpan struct{ start, end time.Time }

// WatchMembers starts a watch over c. The states the running nodes hold now are its baseline:
// a member that is already down is not recorded. Stop ends it.
func WatchMembers(c *Cluster) *MemberWatch {
	w := &MemberWatch{stop: make(chan struct{}), done: make(chan struct{})}
	w.observe(c.committedStates(), time.Now())
	go func() {
		defer close(w.done)
		tick := time.NewTicker(memberWatchEvery)
		defer tick.Stop()
		for {
			select {
			case <-w.stop:
				return
			case <-tick.C:
				w.observe(c.committedStates(), time.Now())
			}
		}
	}()
	return w
}

// committedStates is the committed state of every running node.
func (c *Cluster) committedStates() []cluster.ClusterState {
	var states []cluster.ClusterState
	for _, id := range c.Running() {
		if node, up := c.nodeIfRunning(id); up {
			states = append(states, node.State())
		}
	}
	return states
}

// Stop ends the watch and waits for its poll to return. It may be called more than once.
func (w *MemberWatch) Stop() {
	select {
	case <-w.stop:
	default:
		close(w.stop)
	}
	<-w.done
}

func memberOut(state cluster.MemberState) bool {
	return state == cluster.MemberDown || state == cluster.MemberDead
}

// observe takes one poll's states, oldest first, and records every member that a state newer
// than the last one seen shows down and the one before it did not.
func (w *MemberWatch) observe(states []cluster.ClusterState, now time.Time) {
	slices.SortFunc(states, func(left, right cluster.ClusterState) int { return int(left.StateSeq - right.StateSeq) })
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, state := range states {
		if w.baseline && state.StateSeq <= w.stateSeq {
			continue
		}
		if w.baseline {
			// Every change to the ring moves the epoch by one, so a larger step is a ring the
			// watch never read: a member may have been committed down and active again in it.
			for skipped := w.epoch + 1; skipped < state.Epoch; skipped++ {
				w.missed = append(w.missed, skipped)
			}
			for _, member := range state.Members {
				if memberOut(member.State) && !memberOut(w.states[member.ID]) {
					w.downs = append(w.downs, MemberDown{Node: member.ID, Epoch: uint64(state.Epoch), At: now})
				}
			}
		}
		w.baseline, w.stateSeq, w.epoch = true, state.StateSeq, state.Epoch
		w.states = make(map[string]cluster.MemberState, len(state.Members))
		whole := true
		for _, member := range state.Members {
			w.states[member.ID] = member.State
			whole = whole && member.State == cluster.MemberActive
		}
		open := len(w.parted) > 0 && w.parted[len(w.parted)-1].end.IsZero()
		switch {
		case !whole && !open:
			w.parted = append(w.parted, timeSpan{start: now})
		case whole && open:
			w.parted[len(w.parted)-1].end = now
		}
	}
}

// Downs returns the down commits recorded so far, in the order they were seen.
func (w *MemberWatch) Downs() []MemberDown {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.downs)
}

// MissedEpochs returns the epochs that committed between two polls, so that no poll read
// them. A member committed down and active again inside one is not in Downs, and a write
// lost with it is then reported as lost: the watch never excuses what it did not see.
func (w *MemberWatch) MissedEpochs() []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.missed)
}

// wholeFor reports whether every member was active for one unbroken stretch of at least
// repair between from and to, as far as the watch saw.
func wholeFor(parted []timeSpan, from, to time.Time, repair time.Duration) bool {
	quiet := from
	for _, span := range parted {
		if !span.end.IsZero() && !span.end.After(quiet) {
			continue
		}
		if span.start.After(to) {
			break
		}
		if span.start.Sub(quiet) >= repair {
			return true
		}
		if span.end.IsZero() {
			return false
		}
		quiet = span.end
	}
	return to.Sub(quiet) >= repair
}

// wholeBetween is wholeFor over the stretches the watch recorded.
func (w *MemberWatch) wholeBetween(from, to time.Time, repair time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return wholeFor(w.parted, from, to, repair)
}

// LostWithADownOwner is the declared loss set of acks under the rule the ring states for a
// member committed down: the latest acknowledgement of an id is excused when it had
// fewer copies than a majority and the node that ordered it was committed down afterwards.
//
// lease is the profile's stop bound (step_down_ms + heartbeat_ms): a member's lease can stay
// valid that long after the commit that takes it down, so an acknowledgement it gives inside
// that time is one the new owner never sees either.
//
// repair bounds the other side. A write stays on its owner alone only until its copy has
// caught up, and the copies of a pair agree within the harness's settle budget once the
// cluster is whole: the ledger's quiescence invariant judges that with the same budget, and
// the owner ships its tails again when a member returns to active. So a down commit that comes
// after every member was active for one unbroken repair since the acknowledgement cannot take the
// write, and it is not excused. Pass the Settle the test gives its ledger check.
func (w *MemberWatch) LostWithADownOwner(acks []Ack, lease, repair time.Duration) map[string]string {
	latest := map[string]Ack{}
	for _, ack := range acks {
		latest[ack.ID] = ack
	}
	lost := map[string]string{}
	for id, ack := range latest {
		if reason, excused := w.lostWithADownOwner(ack, lease, repair); excused {
			lost[id] = reason
		}
	}
	return lost
}

// heldByItsOwnerAlone reports whether ack is a write only the node that ordered it may hold:
// fewer copies than a majority confirmed it. An applied answer with fewer copies than its own
// concern needs is BUG-0918's signature, not a write the owner called short, and is never
// excused. (A concern-one write is applied with one copy and may be.)
func heldByItsOwnerAlone(ack Ack) bool {
	if ack.RF == 0 || ack.Copies >= majority(ack.RF) {
		return false
	}
	return ack.Outcome != machine.OutcomeApplied || ack.Copies >= copiesNeeded(ack.Concern, ack.RF)
}

// lostWithADownOwner is the rule for one acknowledgement.
func (w *MemberWatch) lostWithADownOwner(ack Ack, lease, repair time.Duration) (string, bool) {
	if !heldByItsOwnerAlone(ack) {
		return "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, stop := range w.stops {
		if stop.drained && stop.node == ack.ServedBy && ack.At.Before(stop.at) {
			return "", false
		}
	}
	for _, down := range w.downs {
		if down.Node != ack.ServedBy || down.At.Before(ack.At.Add(-lease)) {
			continue
		}
		if wholeFor(w.parted, ack.At, down.At, repair) {
			continue
		}
		return fmt.Sprintf("acked by %s with %d of %d copies (%s), and %s was committed down at epoch %d afterwards", ack.ServedBy, ack.Copies, ack.RF, ack.Outcome, down.Node, down.Epoch), true
	}
	return "", false
}
