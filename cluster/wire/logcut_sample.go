package wire

import (
	"fmt"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// cutStage names a point of an armed attempt at which a test may act or a fault test may kill the process.
type cutStage string

const (
	cutChecked cutStage = "checked" // after the cheap refusals passed, before the pre-check and the sample
	cutLocked  cutStage = "locked"  // after the last pair lock was read, before the pins are read
	cutSampled cutStage = "sampled" // after K was computed
	cutWalked  cutStage = "walked"  // after every other copy answered ready, at or above
	cutSynced  cutStage = "synced"  // after the store sync returned nil
	cutRemoved cutStage = "removed" // after each removal that RemoveOldestSynced reported
)

// atLogCut, when set, runs at each stage of an attempt, on the attempt's goroutine with no lock held; nil in
// production. It is atomic because the automatic pass runs on every tick of every node, so a test that sets or
// restores it races with passes it did not start.
var atLogCut atomic.Pointer[func(n *Node, stage cutStage)]

// runCutHook calls the test hook for stage, if one is set.
func runCutHook(n *Node, stage cutStage) {
	if hook := atLogCut.Load(); hook != nil {
		(*hook)(n, stage)
	}
}

// cutFenceFlags are the pair flags that say a record of the pair may be in the log and not in the store.
const cutFenceFlags = flagReplayNeeded | flagBootReplay | flagFirstApplyFailed

// pairQuiet is the quiet rule of the cut, read under the pair's lock: the pair carries no fence flag and its
// appended position is not above its applied one. A pair read as busy when it is quiet only holds more log; the
// reverse loses a record, so a new flag or a new append site must be judged here.
func pairQuiet(p *cluster.Pair) bool {
	return p.Flags&cutFenceFlags == 0 &&
		(p.AppendedSeq == 0 || !p.AppliedPos.Less(cluster.Position{Epoch: p.AppendedEpoch, Seq: p.AppendedSeq}))
}

// sampledPair is one held pair with a log cursor as the cut read it under the pair's lock.
type sampledPair struct {
	slot    uint16
	db      uint64
	cursor  uint64           // TailCursor, above 0
	applied cluster.Position // AppliedPos, read in the same lock hold
	quiet   bool
}

// cutSample is everything K is computed from, read in the order the proof needs: the log's synced sequence
// first, the lowest hold second, each held pair under its own lock third, the lowest pin fourth.
type cutSample struct {
	synced uint64
	hold   logHold
	pairs  []sampledPair // pairs with cursor > 0 only: about 40 B a pair, for one attempt
	pin    PinnedFloor
	pinned bool
}

// sampleLogCut reads a cutSample. It takes one pair lock at a time through PairSet.WithHeld, which waits for
// each pair's in-flight pipelined writes; no lock is held across another, and no I/O runs under one.
//
// The order is the proof's and must not change. The synced sequence is read before any pair lock, so a record
// appended after a pair's lock was read is above it and is kept. Each pair is read under its lock and not from
// its published view: a first write releases its log-floor hold inside PairSet.With and the view is published
// after that function returns, so a reader of the view can see neither the hold nor the cursor.
func (n *Node) sampleLogCut() cutSample {
	sample := cutSample{synced: n.wal.SyncedSequence()}
	sample.hold = n.floor.lowestHold()
	n.pairs.Held(func(slot uint16, db uint64) {
		n.pairs.WithHeld(slot, db, func(pair *cluster.Pair) {
			if pair.TailCursor != 0 {
				sample.pairs = append(sample.pairs, sampledPair{slot: slot, db: db, cursor: pair.TailCursor, applied: pair.AppliedPos, quiet: pairQuiet(pair)})
			}
		})
	})
	runCutHook(n, cutLocked)
	sample.pin, sample.pinned = n.floors.lowest()
	return sample
}

// cheapestCut is min(S+1, H, P) with the bounds equal to it: the terms of K that need no pair lock. A term with
// no member is left out.
func cheapestCut(synced uint64, hold logHold, pin PinnedFloor, pinned bool) logCutPoint {
	cut := synced + 1
	if hold.found {
		cut = min(cut, hold.at)
	}
	if pinned {
		cut = min(cut, pin.Floor)
	}
	var holders []LogHolder
	if hold.found && hold.at == cut {
		holders = append(holders, LogHolder{Term: TermHold, Slot: hold.slot, DB: hold.db, Boot: hold.boot, At: cut})
	}
	if pinned && pin.Floor == cut {
		holders = append(holders, LogHolder{Term: TermPin, Pin: pin.Kind, Slot: pin.Slot, DB: pin.DB, At: cut})
	}
	if synced+1 == cut {
		holders = append(holders, LogHolder{Term: TermUnsynced, At: cut})
	}
	return logCutPoint{at: cut, holders: holders}
}

// armedCutPoint is K = min(S+1, H, C, P): C is the lowest cursor of the sampled pairs that are not quiet, and a
// term with no member is left out. It is a pure function of the sample and names up to three holders. quietPassed
// counts the quiet pairs whose cursor is below K: the pairs whose records the cut may remove.
func armedCutPoint(sample cutSample) (cut logCutPoint, quietPassed int) {
	cut = cheapestCut(sample.synced, sample.hold, sample.pin, sample.pinned)
	lowestBusy := uint64(0)
	for _, pair := range sample.pairs {
		if !pair.quiet && (lowestBusy == 0 || pair.cursor < lowestBusy) {
			lowestBusy = pair.cursor
		}
	}
	if lowestBusy != 0 && lowestBusy <= cut.at {
		if lowestBusy < cut.at {
			cut = logCutPoint{at: lowestBusy}
		}
		var busy []cutPair
		for _, pair := range sample.pairs {
			if !pair.quiet && pair.cursor == lowestBusy {
				busy = append(busy, cutPair{slot: pair.slot, db: pair.db, cursor: pair.cursor})
			}
		}
		cut.holders = append(cut.holders, lowestPairs(busy, lowestBusy, maxNamedHolders)...)
	}
	if len(cut.holders) > maxNamedHolders {
		cut.holders = cut.holders[:maxNamedHolders]
	}
	for _, pair := range sample.pairs {
		if pair.quiet && pair.cursor < cut.at {
			quietPassed++
		}
	}
	return cut, quietPassed
}

// nothingBelowCheapestCut is the O(1) pre-check: with no pair lock taken, it reports whether no segment lies
// below min(S+1, H, P), the highest K any sample could give, and what holds the log if so.
func (n *Node) nothingBelowCheapestCut(request cutRequest) (nothing bool, holders []LogHolder, err error) {
	synced := n.wal.SyncedSequence()
	hold := n.floor.lowestHold()
	pin, pinned := n.floors.lowest()
	cheapest := cheapestCut(synced, hold, pin, pinned)
	limit := request.target(cheapest.at)
	retained, err := n.wal.RetentionView()
	if err != nil {
		return false, nil, fmt.Errorf("reading what the log retains: %w", err)
	}
	if segments, _ := retained.RemovableThrough(limit - 1); segments > 0 {
		return false, nil, nil
	}
	return true, cheapest.holders, nil
}

// logCutPlan is the sample and K of an attempt with no refusal and no removal, for the tests of K.
func (n *Node) logCutPlan() (cutSample, logCutPoint, int) {
	sample := n.sampleLogCut()
	cut, quietPassed := armedCutPoint(sample)
	return sample, cut, quietPassed
}
