package wire

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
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
	// downOwnerHoldCause is a sending hold with nobody at the other end: the commit that ended this
	// node's ownership was its own down row and no other copy of the slot is up, so no member
	// took the slot. There is no handoff to wait for; the hold ends when this node is active again
	// (BUG-1282).
	downOwnerHoldCause = "this node restarted or was out of reach, the cluster still lists it as down, and no other copy of the slot is up, so the slot waits for the leader to make this node active again, which it asks for by itself once its pairs are ready; 'nodes' shows when it is active"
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

// waitedRefusalLocked is text A: the client refusal for a read or a write on a pair waiting
// for an owed down member. It names the member and the time left, and for a read says nothing
// was returned and omits the request-id sentence. Callers hold h.mu.
func (h *Handoff) waitedRefusalLocked(key pairKey, owed []string, read bool) *cluster.Error {
	names := strings.Join(owed, ", ")
	left := h.waitLeftLocked(owed[0], h.cfg.Clock.BootNow())
	leftText := left.String()
	nothing := "Nothing was written, so a retry with the same request id is safe."
	if read {
		nothing = "Nothing was returned."
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"%s waits for %s, which is down: %s may have ordered writes on this slot while this node was away or catching up, and they may be on no live member. %s Start %s again: the slot opens as soon as %s has answered. If %s stays down the slot opens without it in %s and what only %s held is lost; 'replace-node %s --with %s@<addr> --key-id <key id>' gives up %s's copy now. Run 'nodes' to see %s",
		h.slotOfDatabase(key), names, names, nothing, names, names, names, leftText, names, names, names, names, names)}
}

// waitLogText is text B: the warn log line when a database has slots waiting for a down
// member, once per database, member and epoch, with a reminder each minute.
func waitLogText(slots int, database, member string, left time.Duration) string {
	return fmt.Sprintf("%d slots of %s wait for %s, which is down: %s may have ordered writes on them while this node was away or catching up, so this node serves none of them until %s has answered. Start %s again. If it stays down they open without it in %s and what only %s held is lost; 'replace-node %s --with %s@<addr> --key-id <key id>' gives up %s's copy now. Run 'nodes' to see %s",
		slots, database, member, member, member, member, left, member, member, member, member, member)
}

// waitBackWayOut is the way out of text C. owed says a down commit would make the member
// owed, so the slot keeps waiting for it up to the time left; otherwise the down commit
// opens the slot without what only it held.
func waitBackWayOut(member string, owed bool, left time.Duration) string {
	if owed {
		return fmt.Sprintf("If %s is committed down again the slot keeps waiting for it, %s more at most; 'replace-node %s --with %s@<addr> --key-id <key id>' gives up %s's copy now",
			member, left.String(), member, member, member)
	}
	return fmt.Sprintf("If %s stays unreachable it is committed down again after the cluster's failover_ms and the slot then opens without what only it held; a member that will never come back is replaced with 'replace-node %s --with %s@<addr> --key-id <key id>'",
		member, member, member)
}

// backWaitError is text C: the Tick's error on a pair waiting for members that were committed
// down, are active again and have not answered. It wraps what each of them said, which is a
// peer's backoff on most Ticks.
type backWaitError struct {
	members []string
	text    string
	missing error
}

func (e *backWaitError) Error() string { return e.text + ": " + e.missing.Error() }

func (e *backWaitError) Unwrap() error { return e.missing }

// waitBackError builds text C for the pair where names, waiting for members.
func waitBackError(where string, members []string, wayOut string, missing []error) error {
	return &backWaitError{members: members, missing: errors.Join(missing...), text: fmt.Sprintf(
		"%s waits for %s: it was committed down and is active again, and it has not answered. It may hold writes acknowledged with fewer copies than their concern that no other copy has, so nothing is ordered on the slot until it answers. Run 'nodes' to see it. %s",
		where, strings.Join(members, ", "), wayOut)}
}

// noteBackWaitsLocked logs text C from one Tick's pair errors: once per database, member and
// epoch, and again each minute while the wait lasts. The Tick's error cannot carry it alone: a
// silent member is soon in backoff, and clusterParts.report drops what wraps a backoff (BUG-1268).
// A member that is slow or hung refuses nothing, so its calls end on the Tick's budget, which also
// cuts calls to a healthy member. Such a cut wait is logged only once a member it names has let a
// whole batch call run out. Callers hold h.mu.
func (h *Handoff) noteBackWaitsLocked(pairErrs []pairError, now time.Duration) {
	for _, failed := range pairErrs {
		var back *backWaitError
		if !errors.As(failed.err, &back) {
			continue
		}
		if failed.cut && !slices.ContainsFunc(back.members, func(id string) bool { return h.hungLocked(id, failed.key.db) }) {
			continue
		}
		note := waitNote{db: failed.key.db, member: strings.Join(back.members, ", ")}
		if last, seen := h.backNoted[note]; seen && last.epoch == h.epoch && now-last.at < waitLogReminder {
			continue
		}
		slog.Warn(back.Error())
		// A wait of an earlier epoch is logged again whatever its entry says, so only this epoch's
		// entries are kept.
		maps.DeleteFunc(h.backNoted, func(_ waitNote, last backNoteState) bool { return last.epoch != h.epoch })
		h.backNoted[note] = backNoteState{epoch: h.epoch, at: now}
	}
}

// hungLocked says the last batch call to id for the database ran out with no answer in this epoch.
// Callers hold h.mu.
func (h *Handoff) hungLocked(id string, db uint64) bool {
	epoch, ranOut := h.batchRanOut[batchPeer{peer: id, db: db}]
	return ranOut && epoch == h.epoch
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
		if hp.handedToNobody() {
			return downOwnerHoldCause
		}
		return handoffHoldCause
	}
	return ""
}

// handedToNobody reports a sending hold that names no new owner: this node was committed down as
// the owner and every other copy of the slot was down with it. Callers hold the Handoff's lock.
func (hp *handoffPair) handedToNobody() bool {
	return hp.barrier.Hold == machine.HoldSending && hp.barrier.Peer == ""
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
