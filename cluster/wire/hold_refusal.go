package wire

import (
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The causes a held pair reports, shared by the read gate, the parked-operation refusal and
// every writer's refusal so that one condition reads the same wherever it is met.
const (
	// restartHoldCause is a peer-less awaiting hold: nobody is waited for, the node proves by
	// the lease bound counted from its own start that a previous owner has stopped, then asks every
	// live copy. It names no time: the hold opens at the pair's first use, which may be long after
	// the bound, and lasts while a copy does not answer (BUG-0987, BUG-0848).
	restartHoldCause = "this node restarted and is proving that its copies have stopped and that it holds what they acknowledged before it serves the pair; each pair is proved at its first use after the restart, once step_down_ms + heartbeat_ms have passed since the node started and every live copy of the pair has answered, and a copy that does not answer keeps the pair held ('nodes' shows whether one is down)"
	// handoffHoldCause is a primary handoff with a named previous owner.
	handoffHoldCause = "a primary handoff for it is still open"
	// bootReplayHoldCause is a pair whose log tail the restart could not replay yet because a
	// bucket's declaration is read through the cluster state, which a booting node has not applied
	// (BUG-0760); the node retries on its own.
	bootReplayHoldCause = "this node restarted and is replaying this slot's log tail, which waits for the cluster state to give it a bucket's declaration; it retries on its own"
)

// restartUndecidedPrefix starts every cause of the window after a restart in which the node does not
// yet know which pairs it owns (BUG-0813): its log is not applied, or its ownership check has not seen
// the state that was applied.
const restartUndecidedPrefix = "this node restarted and does not know yet which pairs it owns: "

// restartUndecidedCause says what the undecided window waits for, "" once it is over.
func restartUndecidedCause(logApplied, stateSeen bool) string {
	switch {
	case !logApplied:
		return restartUndecidedPrefix + "it has not applied its own log yet"
	case !stateSeen:
		return restartUndecidedPrefix + "it has applied its log, but its ownership check has not yet caught up with the state that log ended in"
	}
	return ""
}

// awaitingCause is the cause of a pair's awaiting hold: peer-less, or opened inside the stop
// bound after a restart, it is the restart hold.
func awaitingCause(pair cluster.Pair) string {
	if pair.Peer == "" || pair.Flags&flagRestarted != 0 {
		return restartHoldCause
	}
	return handoffHoldCause
}

// HoldCause says why the pair is held on this node, or "" when no barrier is open for it.
// It takes the Handoff's lock, so it must not be called under a pair lock.
func (h *Handoff) HoldCause(slot uint16, db uint64) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	hp := h.pairs[pairKey{slot, db}]
	if hp == nil {
		return ""
	}
	if hp.barrier.Hold != machine.HoldNone {
		h.demandLocked(pairKey{slot, db}, hp)
	}
	switch hp.barrier.Hold {
	case machine.HoldAwaiting:
		return awaitingCause(cluster.Pair{Peer: hp.barrier.Peer, Flags: restartedFlag(hp)})
	case machine.HoldSending:
		return handoffHoldCause
	}
	return ""
}

// barrierOpen says whether a handoff or restart barrier is open for the pair on this node. Unlike
// HoldCause it demands nothing: the copy catch-up queue only asks whether to wait.
func (h *Handoff) barrierOpen(slot uint16, db uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	hp := h.pairs[pairKey{slot, db}]
	return hp != nil && hp.barrier.Hold != machine.HoldNone
}

// notOrderedBecause is the reason a write came back neither positioned nor applied, in words
// a developer can act on. A caller prefixes what was not done and suffixes how to retry.
func (a WriteAnswer) notOrderedBecause() string {
	switch {
	case a.Held && a.HoldCause != "":
		return "its pair is held: " + a.HoldCause
	case a.Held:
		return "its pair is held while a handoff or a replay finishes"
	case a.Forward:
		return "this node is not the owner of its pair"
	}
	return "it was not ordered"
}

// restartedFlag is the pair flag bit for a barrier opened in the restart window.
func restartedFlag(hp *handoffPair) uint8 {
	if hp.restartWindow {
		return flagRestarted
	}
	return 0
}

// notReplayedNoted is when noteNotReplayed last wrote a line, in Unix nanoseconds.
var notReplayedNoted atomic.Int64

// noteNotReplayed writes, at most once per heldNoteEvery, that a request was refused on a pair of
// this node that no barrier holds but whose log tail is not marked replayed, with the pair's flag
// byte. That pair state is the one BUG-0974 reports (minutes, no restart) and nothing else in the
// log says which pair or what its flags were.
func noteNotReplayed(slot uint16, db uint64, pair cluster.Pair) {
	now := time.Now().UnixNano()
	last := notReplayedNoted.Load()
	if now-last < int64(heldNoteEvery) || !notReplayedNoted.CompareAndSwap(last, now) {
		return
	}
	slog.Warn("a request was refused on a pair whose log tail is not marked replayed",
		"slot", slot, "db", db, "flags", pair.Flags, "applied", pair.AppliedPos.String(),
		"hint", "no handoff or restart barrier holds this pair; report this line with the node's log (BUG-0974)")
}
