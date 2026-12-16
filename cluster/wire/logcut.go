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

// The armed log cut (BUG-0829, the C2 log cut spec): when an operator arms it, the node removes,
// once, the log segments wholly below the cut point, oldest first, each removal durable before the
// next. Unarmed, nothing here removes anything.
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
	// WalkMessages, WalkPositions and WalkTook are what asking the other copies cost this attempt: the
	// questions sent, the positions they returned and the time from the first question to the last answer.
	WalkMessages  int
	WalkPositions int
	WalkTook      time.Duration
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
// expiry, and needs the same review as the cut itself.
func (n *Node) AttemptLogCut(ctx context.Context) LogCutOutcome {
	if !n.cut.begin() {
		return LogCutOutcome{Refusal: cutNotRun + "Another attempt of the log cut is running on this node, or the node is stopping. Nothing was done."}
	}
	defer n.cut.end()
	outcome, _ := n.attemptLogCut(ctx, false)
	return outcome
}

// attemptLogCut is one attempt, for a caller that holds the cutter's claim. armed is set for an attempt the
// retention tick started on the sentinel: such an attempt looks for the sentinel once more, after the store
// sync and before its first removal, and removes nothing when it is gone. It does not look again between
// removals: a sentinel taken away after the first removal does not stop the attempt that is running. It
// returns the outcome and the one sentence that says it.
//
// The order is the safety argument (spec 5 and 8) and must not change: the refusals read from memory, the
// pre-check, the sample, K, the walk over the other copies, the store sync, the checks before the first removal, then the
// removals, each made durable by the log before the next.
func (n *Node) attemptLogCut(ctx context.Context, armed bool) (LogCutOutcome, string) {
	// An attempt ends at its next check when the node starts to close, whatever context the caller gave.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(n.stopCtx, cancel)()

	refused := func(outcome LogCutOutcome, refusal string) (LogCutOutcome, string) {
		outcome.Refusal = refusal
		return outcome, refusal
	}
	if refusal := n.cheapRefusal(); refusal != "" {
		return refused(LogCutOutcome{}, refusal)
	}
	nothing, holders, err := n.nothingBelowCheapestCut()
	if err != nil {
		return refused(LogCutOutcome{}, cutNotRun+n.logUnreadable(err))
	}
	if nothing {
		outcome := LogCutOutcome{NothingBelow: true, Holders: holders}
		if len(holders) > 0 {
			outcome.CutAt = holders[0].At
		}
		return outcome, n.nothingBelowLine(outcome)
	}
	sample := n.sampleLogCut()
	cut, quietPassed := armedCutPoint(sample)
	if atLogCut != nil {
		atLogCut(n, cutSampled)
	}
	outcome := LogCutOutcome{CutAt: cut.at, Holders: cut.holders, QuietPassed: quietPassed}
	retained, err := n.wal.RetentionView()
	if err != nil {
		return refused(outcome, cutNotRun+n.logUnreadable(err))
	}
	if segments, _ := retained.RemovableThrough(cut.at - 1); segments == 0 {
		outcome.NothingBelow = true
		return outcome, formatLogCutNothing(outcome, retained, n.databaseLabel)
	}
	const stopping = cutNotRun + "The node is stopping. Nothing was removed; an armed cut is tried again after the restart."
	refusal, walk := n.walkCopies(ctx, sample)
	outcome.WalkMessages, outcome.WalkPositions, outcome.WalkTook = walk.messages, walk.positions, walk.took
	if ctx.Err() != nil {
		return refused(outcome, stopping)
	}
	if refusal != nil {
		return refused(outcome, refusal.text(n.databaseLabel))
	}
	if atLogCut != nil {
		atLogCut(n, cutWalked)
	}
	if ctx.Err() != nil {
		return refused(outcome, stopping)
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
			return refused(outcome, fmt.Sprintf(cutNotRun+"Syncing the store before the cut failed: %v. Nothing was removed and the cut stays armed; it is tried again at the next retention tick. Check the disk under %s.",
				err, filepath.Join(n.cfg.Dir, "badger")))
		}
		floor, vouched := n.cut.markerFloor()
		if !vouched || floor >= cut.at {
			break
		}
		if try == cutSyncTries {
			return refused(outcome, fmt.Sprintf(cutNotRun+"The store's sync marker says the log is needed from sequence %d, below the cut point %d, after %s: other syncs of the store wrote the marker first each time. "+
				"Nothing was removed and the cut stays armed; it is tried again at the next retention tick.", floor, cut.at, count(cutSyncTries, "store sync")))
		}
	}
	if atLogCut != nil {
		atLogCut(n, cutSynced)
	}

	// The checks before the first removal, from memory and one stat.
	if n.cl != nil {
		state := n.raft.State()
		if refusal := n.memberDownRefusal(state); refusal != "" {
			return refused(outcome, refusal)
		}
		if refusal := memberMovingRefusal(state); refusal != "" {
			return refused(outcome, refusal)
		}
		if refusal := n.ownerChangeRefusal(state); refusal != "" {
			return refused(outcome, refusal)
		}
	}
	if armed {
		if _, err := n.cut.files.stat(n.cut.sentinelPath()); errors.Is(err, fs.ErrNotExist) {
			return refused(outcome, cutDisarmed)
		} else if err != nil {
			return refused(outcome, fmt.Sprintf(cutNotRun+"Reading ring/CUT_LOG_ONCE failed: %v. Nothing was removed; it is tried again at the next retention tick. Check the permissions of %s.", err, n.cfg.Dir))
		}
	}

	stopped := func(why string) (LogCutOutcome, string) {
		return refused(outcome, fmt.Sprintf("log cut: stopped after %s. %s", count(outcome.Removed, "segment"), why))
	}
	waited := time.Duration(0)
	for {
		if ctx.Err() != nil {
			return stopped("The node is stopping. The log is intact from its first segment on; an armed cut goes on after the restart.")
		}
		// P is read again before every removal: a catch-up or a seed that started after the sample reads the
		// log from its pin, and no removal may reach a pinned record.
		keep := cut.at
		pin, pinned := n.floors.lowest()
		if pinned && pin.Floor < keep {
			keep = pin.Floor
		}
		removed, freed, err := n.wal.RemoveOldestSynced(keep)
		if err != nil {
			return stopped(fmt.Sprintf("Removing the oldest log segment failed: %v. The log is intact from its first segment on; the cut stays armed and no further segment is removed until the node restarts. Check the permissions of %s.",
				err, filepath.Join(n.cfg.Dir, "wal")))
		}
		if removed {
			outcome.Removed++
			outcome.Bytes += freed
			if atLogCut != nil {
				atLogCut(n, cutRemoved)
			}
			continue
		}
		if retained, err = n.wal.RetentionView(); err != nil {
			return stopped(n.logUnreadable(err))
		}
		if keep == cut.at {
			break
		}
		if left, _ := retained.RemovableThrough(cut.at - 1); left == 0 {
			break
		}
		// Only the pin holds the oldest segment: wait for it a little, then leave the rest to the next tick.
		if waited >= n.cut.pinWait {
			holder := LogHolder{Term: TermPin, Pin: pin.Kind, Slot: pin.Slot, DB: pin.DB, At: pin.Floor}
			return stopped(fmt.Sprintf("The oldest segment is held by %s. The cut stays armed and goes on at a later retention tick, once that has finished.", describeHolder(holder, n.databaseLabel)))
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
