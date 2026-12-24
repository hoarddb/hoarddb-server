package wire

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// cutNotRun opens the sentence of every attempt that a refusal stopped before anything was removed.
const cutNotRun = "log cut: not run. "

// cheapRefusal is refusals 1 to 5 of the cut, in that order, from memory and one pass over the held pairs: it
// takes no pair lock and asks no peer. It returns "" when none holds. LogRetention reports the same sentence, so
// an operator reads why a cut would not run without arming one.
func (n *Node) cheapRefusal() string {
	_, text := n.cheapRefusalKeyed()
	return text
}

// The stop keys of the automatic pass (BUG-0829): one class per way an attempt can end without a removal,
// with no node, database or slot in it, so the pass logs each class once per episode however the sentence
// moves. The cheap refusals' keys are named here; the walk's and the attempt's own are below.
const (
	stopVersion        = "version"
	stopEpoch          = "epoch"
	stopDown           = "down"
	stopMoving         = "moving"
	stopHandover       = "handover"
	stopSeed           = "seed"
	stopNotReady       = "not-ready"
	stopGivenAway      = "given-away"
	stopWalkDown       = "walk-down"
	stopWalkSilent     = "walk-silent"
	stopWalkNotReady   = "walk-not-ready"
	stopWalkBehind     = "walk-behind"
	stopWalkUnknownDB  = "walk-unknown-db"
	stopWalkOutOfTime  = "walk-out-of-time"
	stopSyncFailed     = "sync-failed"
	stopMarkerFloor    = "marker-floor"
	stopLogUnreadable  = "log-unreadable"
	stopRemovalFailed  = "removal-failed"
	stopPin            = "pin"
	stopHolderUnsynced = "holder-unsynced"
	stopHolderHold     = "holder-hold"
	stopHolderPair     = "holder-pair"
	stopHolderPin      = "holder-pin"
	// stopStopping is the node closing; it is never logged.
	stopStopping = "stopping"
	// stopArmed is an armed attempt's own refusal (the sentinel gone or unreadable); a pass never meets it.
	stopArmed = "armed"
)

// cheapRefusalKeyed is cheapRefusal with the stop key of the rule that fired ("" when none did).
func (n *Node) cheapRefusalKeyed() (key, text string) {
	// 1: the cluster's version, never the build's. A member may still be rolled back to a build that cannot
	// open a cut directory until the version that carries the cut is finalized.
	if err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureLogCut); err != nil {
		return stopVersion, cutNotRun + err.Error()
	}
	if n.cl == nil {
		// A one-voter node has no other member, no seed to serve, and every pair with a record is ready.
		return "", ""
	}
	// 2: the gate shipOwnedTails uses. A node whose seed records are not loaded yet is as unsettled.
	committed := n.topology.Committed()
	seeding := n.cl.seeding.Load()
	if epoch, behind := n.cl.lease.BehindEpoch(committed); behind || !n.handoff.Saw(committed) || seeding == nil {
		if !behind {
			epoch = committed
		}
		return stopEpoch, fmt.Sprintf(cutNotRun+"This node has not finished applying cluster epoch %d, so it cannot say which slots it holds. It runs by itself once the node has caught up; 'nodes' shows each member's state.", epoch)
	}
	// 3
	if refusal := n.memberDownRefusal(n.raft.State()); refusal != "" {
		return stopDown, refusal
	}
	if refusal := memberMovingRefusal(n.raft.State()); refusal != "" {
		return stopMoving, refusal
	}
	if refusal := n.ownerChangeRefusal(n.raft.State()); refusal != "" {
		return stopHandover, refusal
	}
	// 4
	if seeds := n.SeedPins(); seeds > 0 {
		copies := "1 slot copy"
		if seeds > 1 {
			copies = fmt.Sprintf("%d slot copies", seeds)
		}
		return stopSeed, cutNotRun + "This node is sending " + copies + " to other members, and they read the log from where they started. It runs by itself when they finish; 'status seeding' shows them."
	}
	// 5: a held pair with no record is ready with no cursor, as on a node that has never seeded.
	states := seeding.slotsView()
	var notReady, givenAway pairTally
	var firstState machine.SlotState
	var newOwner string
	inCopySet := map[uint64]func(slot uint16) (owner string, in bool){}
	n.pairs.Held(func(slot uint16, db uint64) {
		key := pairKey{slot, db}
		switch state := states.State(slot, db); state {
		case machine.SlotAbsent:
		case machine.SlotReady:
			member, read := inCopySet[db]
			if !read {
				member = n.copySetMember(db)
				inCopySet[db] = member
			}
			if owner, in := member(slot); !in && givenAway.add(key) {
				newOwner = owner
			}
		default:
			if notReady.add(key) {
				firstState = state
			}
		}
	})
	if notReady.count > 0 {
		return stopNotReady, fmt.Sprintf(cutNotRun+"Slot %d of database %s is %s on this node%s. It runs by itself when every slot this node holds is ready; 'status seeding' shows them.",
			notReady.first.slot, n.databaseLabel(notReady.first.db), slotStateWord(firstState), notReady.more("not ready"))
	}
	// A ready record of a slot whose copy set this node is not in: the slot was given to another member and
	// the pass that retires the record has not run. The hold on such a slot can have ended at an epoch that
	// had nothing to do with it, before its new owner read this node's log, and the record is what is left
	// on disk to say so. It is the one rule that covers this at one copy, where the walk asks nobody.
	if givenAway.count > 0 {
		return stopGivenAway, fmt.Sprintf(cutNotRun+"This node still has a record of slot %d of database %s, which belongs to node %s now%s, and a slot's new owner is brought level from this node's log. "+
			"It runs by itself when this node has retired the record; 'status seeding' shows them.",
			givenAway.first.slot, n.databaseLabel(givenAway.first.db), newOwner, givenAway.more("in the same state"))
	}
	return "", ""
}

// pairTally counts pairs and keeps the lowest, by database and then slot, for a refusal to name.
type pairTally struct {
	count int
	first pairKey
}

// add counts key and reports whether it is the lowest so far.
func (t *pairTally) add(key pairKey) bool {
	t.count++
	if t.count > 1 && (key.db > t.first.db || key.db == t.first.db && key.slot >= t.first.slot) {
		return false
	}
	t.first = key
	return true
}

// more is the parenthesis that counts the pairs beside the named one, or "".
func (t pairTally) more(what string) string {
	switch {
	case t.count == 2:
		return " (and 1 more slot is " + what + ")"
	case t.count > 2:
		return fmt.Sprintf(" (and %d more slots are %s)", t.count-1, what)
	}
	return ""
}

// copySetMember returns, for database db read once from one committed state, a function that names a slot's
// owner and says whether this node is in the slot's copy set. A database the state does not list has no
// copy sets to be outside of: the walk refuses on it by its own rule.
func (n *Node) copySetMember(db uint64) func(slot uint16) (owner string, in bool) {
	info, table, known := n.topology.copySets(db)
	if !known {
		return func(uint16) (string, bool) { return "", true }
	}
	return func(slot uint16) (string, bool) {
		copies := table.Copies(slot, info.RF)
		if len(copies) == 0 {
			return "", true
		}
		for _, member := range copies {
			if member.ID == n.cfg.NodeID {
				return copies[0].ID, true
			}
		}
		return copies[0].ID, false
	}
}

// slotStateWord is a seed record's state as the cut's refusal names it.
func slotStateWord(state machine.SlotState) string {
	switch state {
	case machine.SlotSeeding:
		return "seeding"
	case machine.SlotRetiring:
		return "retiring"
	case machine.SlotRetired:
		return "retired"
	}
	return "not ready"
}

// memberDownRefusal is refusal 3: a member is committed down and this node holds a pair of a database that
// keeps more than one copy. A down member is in the copy sets and cannot be asked what it holds, so the cut
// does not run past it. It is read from state and one pass over the pair map, and returns "" when it does not hold.
func (n *Node) memberDownRefusal(state cluster.ClusterState) string {
	down := ""
	for _, member := range state.Members {
		if member.State == cluster.MemberDown && (down == "" || member.ID < down) {
			down = member.ID
		}
	}
	if down == "" {
		return ""
	}
	for _, database := range state.Databases {
		if database.RF > 1 && len(n.pairs.HeldSlots(uint64(database.ID))) > 0 {
			return memberDownText(down)
		}
	}
	return ""
}

// memberMovingRefusal is the refusal for a member that is joining or leaving, at any replication factor and
// whatever this node holds. Such a member is in no copy set, or on its way out of them, so the walk does not
// ask it; yet the member that takes a slot over is brought level from the log of the member that held the
// slot until then. A joining member has pulled its slots from the others' stores, and what they acknowledged
// since reaches it only from their logs when it is activated; a leaving member's slots reach their next
// holders the same way. A log cut in that window leaves the new holder with a slot it cannot bring level.
// It returns "" when every member is settled.
func memberMovingRefusal(state cluster.ClusterState) string {
	moving, joining := "", false
	for _, member := range state.Members {
		if (member.State == cluster.MemberJoining || member.State == cluster.MemberLeaving) && (moving == "" || member.ID < moving) {
			moving, joining = member.ID, member.State == cluster.MemberJoining
		}
	}
	switch {
	case moving == "":
		return ""
	case joining:
		return fmt.Sprintf(cutNotRun+"Node %s is joining, and the slots it takes over are brought level from the logs of the members that hold them now, which a cut would shorten. "+
			"It runs by itself when %s is active and its slots have moved; 'nodes' shows each member's state.", moving, moving)
	}
	return fmt.Sprintf(cutNotRun+"Node %s is leaving, and the members that take its slots over are brought level from the logs of the members that hold them now, which a cut would shorten. "+
		"It runs by itself when %s has left; 'nodes' shows each member's state.", moving, moving)
}

// ownerChangeRefusal is the refusal for a slot this node is handing over. The new owner of a slot is brought
// level from the log of the member that held it, and the pair is held here meanwhile. The member that became
// active a moment ago is no longer joining, so this is what keeps the log whole right after its activation.
// The hold is not the whole of it: it ends at the next ring epoch whatever that epoch changes, and from then
// on the ready record of a slot this node gave away refuses the cut (the last of the cheap refusals). A slot
// this node takes over does not count: nobody reads this node's log for it, and the quiet rule keeps what
// the node has not applied. It returns "" when no pair is being handed over.
func (n *Node) ownerChangeRefusal(state cluster.ClusterState) string {
	// The holds of an epoch exist once the epoch has been fed to the handoff. The state that shows a member
	// active can be ahead of that by a moment, and then no pair is held yet for the slots it takes over.
	if !n.handoff.Saw(uint64(state.Epoch)) {
		return fmt.Sprintf(cutNotRun+"This node has not finished applying cluster epoch %d, so it cannot say which slots it holds. It runs by itself once the node has caught up; 'nodes' shows each member's state.", state.Epoch)
	}
	sending, lowest := n.handoff.SendingHolds()
	if sending == 0 {
		return ""
	}
	return ownerChangeText(ownerChange{
		self: n.cfg.NodeID, selfDown: memberIs(state, n.cfg.NodeID, cluster.MemberDown), sending: sending,
		slot: lowest.slot, database: n.databaseLabel(lowest.db), newOwner: n.ownerNow(lowest),
	})
}

// ownerNow is the member ranked first for pair in the table this node routes by, or "" when it has none.
func (n *Node) ownerNow(pair pairKey) string {
	owner, _ := n.copySetMember(pair.db)(pair.slot)
	return owner
}

// memberIs reports whether member id is listed in state with the given member state.
func memberIs(state cluster.ClusterState, id string, want cluster.MemberState) bool {
	for _, member := range state.Members {
		if member.ID == id {
			return member.State == want
		}
	}
	return false
}

// ownerChange is what the sentence about slots being handed over names.
type ownerChange struct {
	self     string
	selfDown bool
	sending  int
	slot     uint16
	database string
	newOwner string
}

// ownerChangeText is the sentence for slots this node is handing over. A node that is itself committed
// down hands its slots to nobody it can name: the others took them over without it, and its holds end
// when it is a member in good standing again. So it does not speak of a new owner catching up.
func ownerChangeText(change ownerChange) string {
	slots := "1 slot"
	if change.sending > 1 {
		slots = fmt.Sprintf("%d slots", change.sending)
	}
	if change.selfDown {
		return fmt.Sprintf(cutNotRun+"This node is committed down, and it holds back %s it held before (slot %d of database %s among them) until it is active again. "+
			"It runs by itself once this node is active and its slots are settled; 'nodes' shows each member's state.", slots, change.slot, change.database)
	}
	to := ""
	if change.newOwner != "" && change.newOwner != change.self {
		to = " to node " + change.newOwner
	}
	among := ""
	if change.sending > 1 {
		among = " among them"
	}
	return fmt.Sprintf(cutNotRun+"This node is handing %s over (slot %d of database %s%s%s), and a slot's new owner is brought level from this node's log. "+
		"It runs by itself when the slots have been handed over; 'nodes' shows each member's state.", slots, change.slot, change.database, to, among)
}

// memberDownText is the one sentence for a member committed down, wherever the cut finds it: with the cheap
// refusals, in the walk, or before the first removal.
func memberDownText(down string) string {
	// Plain verbs, one argument each: the scan of quoted commands in ./cli fills a %s and cannot fill
	// an indexed verb.
	return fmt.Sprintf(cutNotRun+"Node %s is down, so it cannot be asked whether it holds what this node's log would lose. It runs by itself when %s is back. "+
		"If %s will not come back, take it out with 'remove-node %s' or bring up its replacement with 'replace-node %s --with %s@<addr> --key-id <key id>'; "+
		"the cut then runs once its slots have been copied. 'nodes' lists the members.", down, down, down, down, down, down)
}
