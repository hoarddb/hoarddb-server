package harness

// The member watch.
//
// A write acknowledged with fewer copies than its concern is held by the node that ordered it
// and by nobody else. When that node is committed down, whether it was killed, cut off or only
// slow, a copy that was never away takes the pair and opens it without the write. A copy that was
// away meanwhile waits for the node for up to dead_ms, and serves the write if the node comes back
// in that time (BUG-1194). The client was told either way: the applied_degraded text says the write
// "may be lost with [the owner] or on a failover".
//
// A loss set that excuses such a write only when the test itself killed the owner calls every
// other way a member is committed down a lost write (BUG-1001). The watch records what the cluster
// committed about each member, so the loss set is computed from that and not from which faults the
// test applied.

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// MemberDown is one commit that moved a member to down, as the watch saw it.
type MemberDown struct {
	Node  string
	Epoch uint64
	// At is when the watch first read the commit from a running node: at or after the commit,
	// later by at most one poll and the time that node took to apply it.
	At time.Time
}

// memberSpell is what a member's row said from the commit of epoch on.
type memberSpell struct {
	epoch       uint64
	at          time.Time
	state       cluster.MemberState
	incarnation int64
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
	// spells are each member's rows in commit order, one for each change of state or incarnation.
	spells map[string][]memberSpell
	// seen is when the last poll was: a member's last spell lasted at least until then.
	seen   time.Time
	stops  []stopNote
	missed []int64
	// parted are the times some member was not active, in order; the last one is open (its end
	// is the zero time) while a member still is not.
	parted []timeSpan
	// processes is the process the last poll that found each node running saw, and restarts are the
	// changes of it.
	processes map[string]processSeen
	restarts  []processRestart
}

// processSeen is a node's running process and when a poll last saw it.
type processSeen struct {
	process *wire.Node
	at      time.Time
}

// processRestart is a node whose process was replaced by another: the old one was last seen running
// at lastUp, the new one first at upAgain.
type processRestart struct {
	node            string
	lastUp, upAgain time.Time
}

// timeSpan is a stretch of the run; a zero end means it has not ended.
type timeSpan struct{ start, end time.Time }

// WatchMembers starts a watch over c. The states the running nodes hold now are its baseline:
// a member that is already down is not recorded. Stop ends it.
func WatchMembers(c *Cluster) *MemberWatch {
	w := &MemberWatch{stop: make(chan struct{}), done: make(chan struct{})}
	w.poll(c)
	go func() {
		defer close(w.done)
		tick := time.NewTicker(memberWatchEvery)
		defer tick.Stop()
		for {
			select {
			case <-w.stop:
				return
			case <-tick.C:
				w.poll(c)
			}
		}
	}()
	return w
}

// poll reads every running node once.
func (w *MemberWatch) poll(c *Cluster) {
	running := map[string]*wire.Node{}
	var states []cluster.ClusterState
	for _, id := range c.Running() {
		if node, up := c.nodeIfRunning(id); up {
			running[id] = node
			states = append(states, node.State())
		}
	}
	now := time.Now()
	w.noteProcesses(running, now)
	w.observe(states, now)
}

// noteProcesses records the nodes that run another process than the last one seen of them.
func (w *MemberWatch) noteProcesses(running map[string]*wire.Node, now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.processes == nil {
		w.processes = map[string]processSeen{}
	}
	for id, process := range running {
		if before, seen := w.processes[id]; seen && before.process != process {
			w.restarts = append(w.restarts, processRestart{node: id, lastUp: before.at, upAgain: now})
		}
		w.processes[id] = processSeen{process: process, at: now}
	}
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
	w.seen = now
	if w.spells == nil {
		w.spells = map[string][]memberSpell{}
	}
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
			known := w.spells[member.ID]
			if len(known) == 0 || known[len(known)-1].state != member.State || known[len(known)-1].incarnation != member.Incarnation {
				w.spells[member.ID] = append(known, memberSpell{epoch: uint64(state.Epoch), at: now, state: member.State, incarnation: member.Incarnation})
			}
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

// wholeUntil reports whether every member was active from the time at to the down commit at
// downAt, as far as the watch saw. For a time just after the commit it says whether every member was
// active when it came: a stretch that was open then lasts until the member that went down is back.
func wholeUntil(parted []timeSpan, at, downAt time.Time) bool {
	return !slices.ContainsFunc(parted, func(span timeSpan) bool {
		return span.start.Before(downAt) && (span.end.IsZero() || span.end.After(at))
	})
}

// waitCouldNotKeep says why the ring's wait for the member of down could not keep what only it
// held, or "" when the member was back in time. spells are that member's. A return shorter than
// lease is no return: a member is asked only after it has been back for a stop bound, and the
// wait's clock does not restart, so a flapping member is waited for from its first down commit.
// restarts are every node's: each one of the waiting node during the wait charges it
// wire.HoldWaitRestartCharge.
func waitCouldNotKeep(spells []memberSpell, restarts []processRestart, down MemberDown, seen time.Time, lease, deadAfter time.Duration) string {
	first := slices.IndexFunc(spells, func(spell memberSpell) bool { return spell.epoch >= down.Epoch })
	if first < 0 {
		return ""
	}
	awayUntil := seen
	for i, spell := range spells[first:] {
		if spell.incarnation != spells[first].incarnation || spell.state == cluster.MemberJoining {
			return fmt.Sprintf("was replaced at epoch %d", spell.epoch)
		}
		if spell.state == cluster.MemberDead || spell.state == cluster.MemberRemoved {
			return fmt.Sprintf("was committed %s at epoch %d", spell.state, spell.epoch)
		}
		if spell.state == cluster.MemberDown {
			continue
		}
		last := first+i == len(spells)-1
		if last || spells[first+i+1].at.Sub(spell.at) >= lease {
			awayUntil = spell.at
			break
		}
	}
	if awayUntil.Sub(down.At) >= deadAfter {
		return fmt.Sprintf("did not come back for dead_ms (%s)", deadAfter)
	}
	if node, times := mostRestartedBetween(restarts, down.Node, down.At, awayUntil); awayUntil.Sub(down.At)+time.Duration(times)*wire.HoldWaitRestartCharge >= deadAfter {
		return fmt.Sprintf("was still away when %s, which may have waited for it, had restarted %d times: each restart takes %s off the wait of dead_ms (%s)", node, times, wire.HoldWaitRestartCharge, deadAfter)
	}
	return ""
}

// mostRestartedBetween is the node other than except whose process was replaced most often between
// from and to, and how often. A process that stopped before from had no wait to charge.
func mostRestartedBetween(restarts []processRestart, except string, from, to time.Time) (node string, times int) {
	counts := map[string]int{}
	for _, restart := range restarts {
		if restart.node == except || restart.lastUp.Before(from) || !restart.upAgain.Before(to) {
			continue
		}
		counts[restart.node]++
		if counts[restart.node] > times {
			node, times = restart.node, counts[restart.node]
		}
	}
	return node, times
}

// LostWithADownOwner is the declared loss set of acks under the rule the ring states for a
// member committed down. The latest acknowledgement of an id is excused when it had fewer copies
// than a majority, the node that ordered it was committed down afterwards, and one of these holds:
//
//   - every member was active from the acknowledgement to that down commit. The copy was slow, not
//     away, so it takes the pair without waiting (the contract's straggler). This is lenient for a
//     copy that restarted without being committed down: the ring waits there, and a write it loses
//     all the same is excused.
//   - the orderer was then declared dead, replaced or removed before it was back.
//   - the orderer stayed away for the profile's dead_ms from that commit, when the wait ends. A
//     return too short for it to be asked does not count as one. Each restart of another node in
//     that time counts as a minute of it, the charge the ring puts on a waiting node's restart. The
//     watch does not know which node waited, so this is lenient when a node that did not wait
//     restarted; it changes nothing unless dead_ms is within the charge.
//
// Any other short acknowledgement is one the wait must keep, so losing it fails the run. The watch
// sees commits, not answers: a member that is active and silent counts as back.
//
// The profile's stop bound (step_down_ms + heartbeat_ms) is how long a member's lease can stay
// valid after the commit that takes it down, so an acknowledgement it gives inside that time
// is one the new owner never sees either.
//
// repair bounds the other side. A write stays on its owner alone only until its copy has
// caught up, and the copies of a pair agree within the harness's settle budget once the
// cluster is whole: the ledger's quiescence invariant judges that with the same budget, and
// the owner ships its tails again when a member returns to active. So a down commit that comes
// after every member was active for one unbroken repair since the acknowledgement cannot take the
// write, and it is not excused. Pass the Settle the test gives its ledger check.
func (w *MemberWatch) LostWithADownOwner(acks []Ack, profile Profile, repair time.Duration) map[string]string {
	latest := map[string]Ack{}
	for _, ack := range acks {
		latest[ack.ID] = ack
	}
	lost := map[string]string{}
	for id, ack := range latest {
		if reason, excused := w.lostWithADownOwner(ack, profile, repair); excused {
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
func (w *MemberWatch) lostWithADownOwner(ack Ack, profile Profile, repair time.Duration) (string, bool) {
	if !heldByItsOwnerAlone(ack) {
		return "", false
	}
	lease := profile.StopBound()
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
		why := "every member was active until then"
		if !wholeUntil(w.parted, ack.At, down.At) {
			why = waitCouldNotKeep(w.spells[down.Node], w.restarts, down, w.seen, lease, time.Duration(profile["dead_ms"])*time.Millisecond)
			if why == "" {
				continue
			}
			why = "it " + why
		}
		return fmt.Sprintf("acked by %s with %d of %d copies (%s), and %s was committed down at epoch %d afterwards; %s", ack.ServedBy, ack.Copies, ack.RF, ack.Outcome, down.Node, down.Epoch, why), true
	}
	return "", false
}
