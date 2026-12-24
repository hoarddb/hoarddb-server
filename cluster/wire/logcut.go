package wire

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"time"
)

// The armed log cut (BUG-0829): when an operator arms it, the node removes, once, the log segments
// wholly below the cut point, oldest first, each removal durable before the next. Unarmed, nothing
// here removes anything.
//
// Cost: nothing per bucket and nothing at rest per pair. Lock order: an attempt takes one pair lock
// at a time, never a pair lock across another, a store sync, a removal or a file call.

// LogCutOutcome is what one armed attempt did. Exactly one of Removed > 0, Refusal != "" and NothingBelow holds,
// except that a pin or a failed removal can leave Removed > 0 with Refusal set and Done false.
type LogCutOutcome struct {
	// Removed and Bytes are the segments this attempt removed and their size.
	Removed int
	Bytes   int64
	// CutAt is K, the lowest log sequence the attempt kept; 0 when it ended before the sample.
	CutAt uint64
	// Holders are the bounds equal to CutAt, at most three (LogHolder of the retention report).
	Holders []LogHolder
	// QuietPassed is the number of held pairs with a cursor that did not hold K because they were quiet.
	QuietPassed int
	// NothingBelow is set when no segment lies below the cut point: not an error, the cut stays armed.
	NothingBelow bool
	// Refusal is the operator's sentence for an attempt that removed nothing, "" otherwise (rule 3: it names
	// the thing and what to run).
	Refusal string
	// Done is set when nothing is left below CutAt after removals: the caller disarms.
	Done bool
	// StopKey is the class of the exit that ended an attempt without a removal ("" when it removed something or
	// found nothing below): the automatic pass logs each class once per episode.
	StopKey string
	// Policy is Q, the automatic pass's policy bound, 0 when the attempt had none (the armed cut and AttemptLogCut).
	Policy uint64
	// WalkMessages, WalkPositions and WalkTook are what asking the other copies cost this attempt: the
	// questions sent, the positions they returned and the time from the first question to the last answer.
	WalkMessages  int
	WalkPositions int
	WalkTook      time.Duration
}

// cutRequest says what starts an attempt and what it may add to the cut's own bound K (BUG-0829). An armed
// attempt is the operator's; a pass is the retention tick's own, with no sentinel. bounded is set when the
// policy (the age window and the byte cap) bounds the attempt at policy, a keepFrom as RemoveOldestSynced takes
// it; an unbounded request is K alone, which is what the armed cut and AttemptLogCut run. The target of the
// attempt is T = min(K, policy), never above K: the policy only ever keeps more.
type cutRequest struct {
	armed   bool
	pass    bool
	policy  uint64
	bounded bool
}

// target is T for the cut point k.
func (r cutRequest) target(k uint64) uint64 {
	if r.bounded {
		return min(k, r.policy)
	}
	return k
}

// AttemptLogCut runs one attempt of the log cut now, whether or not ring/CUT_LOG_ONCE exists, and returns
// what it did. It removes a segment only after every refusal of the cut passed, the store was synced, and the
// checks before the first removal passed. Safe to call concurrently: a second call made while one runs returns
// a Refusal that says so and does nothing.
//
// It stays exported, and is not a test-only seam, for one reason: the tests of the cut against other members
// live in cluster/harness, another package, and drive attempts directly because a harness node's retention
// tick is a minute apart. Nothing in the server or the CLI calls it: an operator's only way to a cut is the
// sentinel, which the retention tick reads. A caller added outside the tests bypasses the arming and its
// expiry, and needs the same care as the cut itself.
func (n *Node) AttemptLogCut(ctx context.Context) LogCutOutcome {
	if !n.cut.begin() {
		return LogCutOutcome{Refusal: cutNotRun + "Another attempt of the log cut is running on this node, or the node is stopping. Nothing was done."}
	}
	defer n.cut.end()
	outcome, _ := n.attemptLogCut(ctx, cutRequest{})
	return outcome
}

// attemptLogCut is one attempt, for a caller that holds the cutter's claim. request.armed is set for an attempt the
// retention tick started on the sentinel: such an attempt looks for the sentinel once more, after the store
// sync and before its first removal, and removes nothing when it is gone. It does not look again between
// removals: a sentinel taken away after the first removal does not stop the attempt that is running. It
// returns the outcome and the one sentence that says it.
//
// The order is the safety argument and must not change: the refusals read from memory, the pre-check, the
// sample, K, the walk over the other copies, the store sync, the checks before the first removal, then the
// removals, each made durable by the log before the next.
func (n *Node) attemptLogCut(ctx context.Context, request cutRequest) (LogCutOutcome, string) {
	// An attempt ends at its next check when the node starts to close, whatever context the caller gave.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(n.stopCtx, cancel)()

	refused := func(outcome LogCutOutcome, key, refusal string) (LogCutOutcome, string) {
		outcome.Refusal, outcome.StopKey = refusal, key
		return outcome, refusal
	}
	if key, refusal := n.cheapRefusalKeyed(); refusal != "" {
		return refused(LogCutOutcome{}, key, refusal)
	}
	runCutHook(n, cutChecked)
	nothing, holders, err := n.nothingBelowCheapestCut(request)
	if err != nil {
		return refused(LogCutOutcome{}, stopLogUnreadable, cutNotRun+n.logUnreadable(err))
	}
	if nothing {
		outcome := LogCutOutcome{NothingBelow: true, Holders: holders, StopKey: holderKey(holders)}
		if len(holders) > 0 {
			outcome.CutAt = holders[0].At
		}
		return outcome, n.nothingBelowLine(outcome)
	}
	sample := n.sampleLogCut()
	cut, quietPassed := armedCutPoint(sample)
	runCutHook(n, cutSampled)
	target := request.target(cut.at)
	outcome := LogCutOutcome{CutAt: cut.at, Holders: cut.holders, QuietPassed: quietPassed}
	if request.bounded {
		outcome.Policy = request.policy
	}
	retained, err := n.wal.RetentionView()
	if err != nil {
		return refused(outcome, stopLogUnreadable, cutNotRun+n.logUnreadable(err))
	}
	if segments, _ := retained.RemovableThrough(target - 1); segments == 0 {
		outcome.NothingBelow, outcome.StopKey = true, holderKey(cut.holders)
		return outcome, formatLogCutNothing(outcome, retained, n.databaseLabel)
	}
	const stopping = cutNotRun + "The node is stopping. Nothing was removed; an armed cut is tried again after the restart."
	refusal, walk := n.walkCopies(ctx, sample)
	outcome.WalkMessages, outcome.WalkPositions, outcome.WalkTook = walk.messages, walk.positions, walk.took
	if ctx.Err() != nil {
		return refused(outcome, stopStopping, stopping)
	}
	if refusal != nil {
		return refused(outcome, refusal.key(), refusal.text(n.databaseLabel))
	}
	runCutHook(n, cutWalked)
	if ctx.Err() != nil {
		return refused(outcome, stopStopping, stopping)
	}

	// The data-safety step: a commit that is applied and not yet synced has only its log record as a durable
	// copy, so the store is synced before the first removal and never after it.
	//
	// A sync that returns nil has not always written the store's sync marker: when another sync wrote one at a
	// higher version first, this one writes nothing, and the marker's log floor is the one the other sync
	// sampled, possibly before this attempt read the log's synced sequence. A node killed with a marker floor
	// below the log's first sequence refuses to open. So the floor on disk is read after the sync, and the
	// sync is made again while it is below the cut point: a sync that starts now samples a floor at or above
	// it, because the synced sequence only rises and a hold registered since the sample is above it.
	for try := 1; ; try++ {
		if err := n.cut.sync(); err != nil {
			return refused(outcome, stopSyncFailed, fmt.Sprintf(cutNotRun+"Syncing the store before the cut failed: %v. Nothing was removed and the cut stays armed; it is tried again at the next retention tick. Check the disk under %s.",
				err, filepath.Join(n.cfg.Dir, "badger")))
		}
		floor, vouched := n.cut.markerFloor()
		if !vouched || floor >= cut.at {
			break
		}
		if try == cutSyncTries {
			return refused(outcome, stopMarkerFloor, fmt.Sprintf(cutNotRun+"The store's sync marker says the log is needed from sequence %d, below the cut point %d, after %s: other syncs of the store wrote the marker first each time. "+
				"Nothing was removed and the cut stays armed; it is tried again at the next retention tick.", floor, cut.at, count(cutSyncTries, "store sync")))
		}
	}
	runCutHook(n, cutSynced)

	// The checks before the first removal: the cheap refusals as a whole, then one stat. A seed that opened,
	// or a member that joined, seeded, took a write through this node and was activated, between the cheap
	// refusals above and the sample is seen only here: an open seed holds no log floor, and the record of a
	// slot given away outlives the hold on it. The refusals read memory only, so after the store sync they
	// take no pair lock and do no I/O. A move that starts after this point started after the sample and
	// needs nothing below the cut point.
	if key, refusal := n.cheapRefusalKeyed(); refusal != "" {
		return refused(outcome, key, refusal)
	}
	if request.armed {
		if _, err := n.cut.files.stat(n.cut.sentinelPath()); errors.Is(err, fs.ErrNotExist) {
			return refused(outcome, stopArmed, cutDisarmed)
		} else if err != nil {
			return refused(outcome, stopArmed, fmt.Sprintf(cutNotRun+"Reading ring/CUT_LOG_ONCE failed: %v. Nothing was removed; it is tried again at the next retention tick. Check the permissions of %s.", err, n.cfg.Dir))
		}
	}

	stopped := func(key, why string) (LogCutOutcome, string) {
		return refused(outcome, key, fmt.Sprintf("log cut: stopped after %s. %s", count(outcome.Removed, "segment"), why))
	}
	waited := time.Duration(0)
	for {
		if ctx.Err() != nil {
			return stopped(stopStopping, "The node is stopping. The log is intact from its first segment on; an armed cut goes on after the restart.")
		}
		// P is read again before every removal: a catch-up or a seed that started after the sample reads the
		// log from its pin, and no removal may reach a pinned record.
		keep := target
		pin, pinned := n.floors.lowest()
		if pinned && pin.Floor < keep {
			keep = pin.Floor
		}
		removed, freed, err := n.wal.RemoveOldestSynced(keep)
		if err != nil {
			return stopped(stopRemovalFailed, fmt.Sprintf("Removing the oldest log segment failed: %v. The log is intact from its first segment on; the cut stays armed and no further segment is removed until the node restarts. Check the permissions of %s.",
				err, filepath.Join(n.cfg.Dir, "wal")))
		}
		if removed {
			outcome.Removed++
			outcome.Bytes += freed
			runCutHook(n, cutRemoved)
			continue
		}
		if retained, err = n.wal.RetentionView(); err != nil {
			return stopped(stopLogUnreadable, n.logUnreadable(err))
		}
		if keep == target {
			break
		}
		if left, _ := retained.RemovableThrough(target - 1); left == 0 {
			break
		}
		// Only the pin holds the oldest segment: wait for it a little, then leave the rest to the next tick.
		if waited >= n.cut.pinWait {
			holder := LogHolder{Term: TermPin, Pin: pin.Kind, Slot: pin.Slot, DB: pin.DB, At: pin.Floor}
			return stopped(stopPin, fmt.Sprintf("The oldest segment is held by %s. The cut stays armed and goes on at a later retention tick, once that has finished.", describeHolder(holder, n.databaseLabel)))
		}
		timer := time.NewTimer(cutPinPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		waited += cutPinPoll
	}
	if outcome.Removed == 0 {
		// The segments below K went between the check and the loop: nothing is left to do.
		outcome.NothingBelow = true
		return outcome, formatLogCutNothing(outcome, retained, n.databaseLabel)
	}
	outcome.Done = true
	line := formatLogCutDone(outcome, retained, n.databaseLabel)
	if request.pass {
		line = formatLogPassDone(outcome, retained, n.cfg.LogPolicy)
	}
	slog.Info(line)
	return outcome, line
}

// nothingBelowLine is formatLogCutNothing for an outcome of the pre-check, which read no retention view.
func (n *Node) nothingBelowLine(outcome LogCutOutcome) string {
	retained, err := n.wal.RetentionView()
	if err != nil {
		return cutNotRun + n.logUnreadable(err)
	}
	return formatLogCutNothing(outcome, retained, n.databaseLabel)
}

// logUnreadable is the sentence for an attempt that could not list the log's segments.
func (n *Node) logUnreadable(err error) string {
	return fmt.Sprintf("Reading the log's segments failed: %v. The cut stays armed; it is tried again at the next retention tick. "+
		"Check that %s exists and is readable by the user the server runs as.", err, filepath.Join(n.cfg.Dir, "wal"))
}

// holderKey is the stop key of a cut that stopped with no refusal because its bound K lies below what the policy
// wants removed: the class of the first holder's term.
func holderKey(holders []LogHolder) string {
	if len(holders) == 0 {
		return stopHolderUnsynced
	}
	switch holders[0].Term {
	case TermHold:
		return stopHolderHold
	case TermPair:
		return stopHolderPair
	case TermPin:
		return stopHolderPin
	}
	return stopHolderUnsynced
}
