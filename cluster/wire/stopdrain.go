package wire

import (
	"log/slog"
	"time"
)

// stopDrainPoll is how often the drain looks at the pairs it found lacking. A large candidate list is
// looked at less often (drainPollFor).
const (
	stopDrainPoll    = 25 * time.Millisecond
	stopDrainPollMax = 250 * time.Millisecond
	// stopDrainLogEvery is how often a drain that is still waiting says so.
	stopDrainLogEvery = time.Second

	// reshipAfter is how long a drain waits for a frame in flight before it sends the frames again.
	reshipAfter = time.Second
)

// StopDrainResult is what a clean stop's drain found. The zero value means the drain did not run:
// the node was killed, was not serving, had no cluster or was diverged.
type StopDrainResult struct {
	// Drained is true when every copy held what this node acknowledged when the stop went on.
	Drained bool
	// Pairs is how many owned pairs a copy still lacked when the drain ended.
	Pairs int
	// Copies counts those pairs by copy id.
	Copies map[string]int
	// Unchecked is true when the node had not finished checking its copies since it started, so it
	// could not say what they lack.
	Unchecked bool
	// Took is how long the drain ran, from the start of the stop.
	Took time.Duration
	// Returned is when BeginStop returned.
	Returned time.Time
}

// StopDrainResult is what BeginStop found; the zero value before it ran or when it did not.
func (n *Node) StopDrainResult() StopDrainResult {
	n.stopMu.Lock()
	defer n.stopMu.Unlock()
	return n.stopResult
}

// BeginStop is the first step of a clean stop: the node refuses new writes with STOPPING (UNAVAILABLE
// while the cluster version does not carry that code, Writer.StoppingCode), hands
// leadership over, and waits up to replication.stop_drain_ms for its copies to hold what it
// acknowledged, so that a copy that takes its slots over has the records the node ordered. It never
// refuses to stop: past the bound it logs what is left and returns. A server calls it before it
// closes its listeners, so a driver is refused on a live connection; Close calls it for every
// caller that has no listeners. It runs once, and not at all for a node that was killed, is not
// serving, is diverged or has no cluster.
func (n *Node) BeginStop() {
	n.stopOnce.Do(func() {
		if n.abrupt.Load() || n.cl == nil || n.cl.repl == nil || n.writer == nil || !n.cl.serving.Load() || n.loadingStage() == ServingDiverged {
			return
		}
		result := n.drain()
		result.Returned = time.Now()
		n.stopMu.Lock()
		n.stopResult = result
		n.stopMu.Unlock()
	})
}

// drain is BeginStop's body. The deadline counts from here, before the handover, so the handover
// and the wait share one budget.
func (n *Node) drain() StopDrainResult {
	started := time.Now()
	budget := n.stopDrain()
	deadline := started.Add(budget)
	repl := n.cl.repl
	if budget == 0 {
		return n.reportDrain(repl.OwedPairs(started), started, 0)
	}
	// The flag first: a write acknowledged after a clean first scan would otherwise be unprotected.
	n.writer.BeginRefusing()
	n.handLeadershipOver()
	scan := repl.OwedPairs(time.Now())
	if len(scan.Unanswering) > 0 {
		// A mark is old evidence: a copy that failed three sends while it restarted may be back now. Give
		// each marked copy a fresh chance; one that really is gone fails its sends again and is marked
		// again within a second, and the drain then leaves it.
		for peer := range scan.Unanswering {
			repl.Resync(peer)
		}
		scan = repl.OwedPairs(time.Now())
	}
	said := scan.Pairs > 0
	if said {
		slog.Info(drainStartedLine(n.drainFacts(scan, budget)))
	}
	owedAtStart := scan.Pairs
	lastSaid := time.Now()
	reshipped := false
	// A crash simulated mid-wait ends the wait: a killed node does not keep draining.
	for time.Now().Before(deadline) && !n.abrupt.Load() {
		if scan.Waitable == 0 {
			// Everything still owed is on a copy that cannot answer, or nothing is: once no write is
			// inside the ordering section nothing new can be queued, and the final scan says so.
			if !n.waitNoWriteOrdering(deadline) {
				break
			}
			scan = repl.OwedPairs(time.Now())
			if scan.Waitable == 0 {
				break
			}
			if !said {
				said = true
				slog.Info(drainStartedLine(n.drainFacts(scan, budget)))
			}
			owedAtStart = max(owedAtStart, scan.Pairs)
			continue
		}
		time.Sleep(min(drainPollFor(len(scan.Candidates())), time.Until(deadline)))
		scan = repl.OwedPairsAmong(time.Now(), scan.Candidates())
		if !reshipped && time.Since(started) >= reshipAfter && scan.Pairs > 0 {
			reshipped = true
			repl.ReshipAwaiting(scan.Candidates())
		}
		if time.Since(lastSaid) >= stopDrainLogEvery && scan.Pairs > 0 {
			lastSaid = time.Now()
			slog.Info(drainProgressLine(n.drainFacts(scan, budget), time.Until(deadline)))
		}
	}
	// The scan after the loop is a full one: it also catches a pair a late write enqueued.
	return n.reportDrain(repl.OwedPairs(time.Now()), started, owedAtStart)
}

// reportDrain logs the outcome of a drain that ended, and returns it. owedAtStart is how many pairs
// the drain found owed at most, so a drain that found nothing from the start stays silent.
func (n *Node) reportDrain(scan Owed, started time.Time, owedAtStart int) StopDrainResult {
	facts := n.drainFacts(scan, n.stopDrain())
	result := StopDrainResult{Pairs: scan.Pairs, Copies: scan.PerCopy, Took: time.Since(started)}
	switch {
	case scan.Pairs > 0 && scan.Waitable == 0:
		slog.Warn(drainUnansweringLine(facts))
	case scan.Pairs > 0:
		slog.Warn(drainBoundLine(facts))
	case n.unchecked():
		result.Unchecked = true
		slog.Warn(drainUncheckedLine())
	default:
		result.Drained = true
		if owedAtStart > 0 {
			slog.Info(drainedLine(drainFacts{node: n.cfg.NodeID, pairs: owedAtStart}, result.Took))
		}
	}
	return result
}

// unchecked is true when this node has not finished checking its copies since it started, so an
// empty scan proves nothing. A one-member ring and a cluster with no replicated database have no
// copy to check.
func (n *Node) unchecked() bool {
	if n.cl.tailsChecked.Load() {
		return false
	}
	state := n.raft.State()
	if leaseMemberCount(state) <= 1 {
		return false
	}
	for _, database := range state.Databases {
		if database.RF > 1 {
			return true
		}
	}
	return false
}

func (n *Node) drainFacts(scan Owed, budget time.Duration) drainFacts {
	return drainFacts{node: n.cfg.NodeID, budget: budget, pairs: scan.Pairs, perCopy: scan.PerCopy, refusal: n.writer.StoppingCode()}
}

// drainPollFor widens the poll with the candidate list: at 800,000 candidates it polls at the cap,
// not forty times a second.
func drainPollFor(candidates int) time.Duration {
	return min(max(stopDrainPoll, time.Duration(candidates)*time.Millisecond/1000), stopDrainPollMax)
}

// waitNoWriteOrdering waits until no write is inside the ordering section, or the deadline. It
// reports whether it got there.
func (n *Node) waitNoWriteOrdering(deadline time.Time) bool {
	for n.writer.Ordering() != 0 {
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}
