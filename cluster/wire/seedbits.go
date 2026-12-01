package wire

import (
	"slices"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// seedRowKey names one committed SEEDED row.
type seedRowKey struct {
	node string
	db   int64
}

// seedBitRows indexes ClusterState.SeedBitmaps once, so a caller that reads many slots does
// not rescan the rows for each.
type seedBitRows map[seedRowKey][]byte

// newSeedBitRows indexes the committed SEEDED rows of state. The bitmaps are shared with
// state and must not be written.
func newSeedBitRows(state cluster.ClusterState) seedBitRows {
	rows := make(seedBitRows, len(state.SeedBitmaps))
	for _, row := range state.SeedBitmaps {
		rows[seedRowKey{node: row.Node, db: row.DBID}] = row.Bits
	}
	return rows
}

// Holds says whether node has the committed SEEDED bit for slot of database db. An absent
// row, a short row and a row the machine cannot read all answer false: a bit the gate cannot
// read is a pair not yet reported, so the joiner waits rather than activating on it.
func (rows seedBitRows) Holds(node string, db int64, slot uint16) bool {
	bits, ok := rows[seedRowKey{node: node, db: db}]
	if !ok {
		return false
	}
	on, err := machine.Bit(bits, slot)
	return err == nil && on
}

// joinerGap is what a joining member has not yet reported ready.
type joinerGap struct {
	Missing, Total int
	Database       string // the first database with a missing pair, "" when none
	Slot           uint16 // the first missing slot of that database
}

// activationGap counts the pairs id will hold at its activation and how many of them have no
// committed SEEDED bit for id. It reads only state: no record, no round trip to the joiner.
//
// Cost (rule 11): the placement lookup is made once per slot and distinct replication factor,
// not once per database, then one bit test per held pair; nothing per bucket and nothing kept.
func activationGap(state cluster.ClusterState, id string) joinerGap {
	table := reconcilePlacingTable(state, id)
	idRows := make(map[int64][]byte, len(state.SeedBitmaps))
	for _, row := range state.SeedBitmaps {
		if row.Node == id {
			idRows[row.DBID] = row.Bits
		}
	}
	heldSlots := map[int][]uint16{} // replication factor -> the slots id is a copy of
	var gap joinerGap
	for _, database := range state.Databases {
		rf := int(database.RF)
		slots, known := heldSlots[rf]
		if !known {
			for slot := range uint16(storage.SlotCount) {
				if slices.ContainsFunc(table.Copies(slot, rf), func(m cluster.Member) bool { return m.ID == id }) {
					slots = append(slots, slot)
				}
			}
			heldSlots[rf] = slots
		}
		bits := idRows[database.ID]
		for _, slot := range slots {
			gap.Total++
			// A missing, short or unreadable row is a pair not yet reported (Holds).
			if on, err := machine.Bit(bits, slot); err != nil || !on {
				gap.Missing++
				if gap.Database == "" {
					gap.Database, gap.Slot = database.Name, slot
				}
			}
		}
	}
	return gap
}

// droppedGap is a copy that an activation would take out of a pair's copy set while the copy
// has no committed SEEDED bit for the pair.
type droppedGap struct {
	Member   cluster.Member
	Database string
	Slot     uint16
}

// droppedCopyGap names the first pair whose copy set loses a member at id's activation while that
// member has no committed SEEDED bit for it (BUG-0842 path 1). Such a member may be a copy that
// finished a seed inside the copy set and has served and been counted for writes, but whose bit
// its reporter has not committed yet: once out of the copy set, the promotion rule
// (Handoff.holdersOf) would never ask it. Nothing else can be read here: a copy that is still
// seeding looks the same, and is waited for too. It reads only state: no record, no round trip.
func droppedCopyGap(state cluster.ClusterState, id string) (droppedGap, bool) {
	before, after := cluster.BuildTable(state), reconcilePlacingTable(state, id)
	rows := newSeedBitRows(state)
	for _, database := range state.Databases {
		rf := int(database.RF)
		for slot := range uint16(storage.SlotCount) {
			kept := after.Copies(slot, rf)
			for _, member := range before.Copies(slot, rf) {
				if rows.Holds(member.ID, database.ID, slot) || slices.ContainsFunc(kept, func(m cluster.Member) bool { return m.ID == member.ID }) {
					continue
				}
				return droppedGap{Member: member, Database: database.Name, Slot: slot}, true
			}
		}
	}
	return droppedGap{}, false
}

// activationGapOfView is activationGap read from the shared membership view, so the health probe
// copies no state: the view's slices are the committed state's own and are only read here.
func activationGapOfView(view cluster.MembershipView, id string) joinerGap {
	return activationGap(cluster.ClusterState{Members: view.Members, Voters: view.Voters, Databases: view.Databases, SeedBitmaps: view.SeedBitmaps}, id)
}
