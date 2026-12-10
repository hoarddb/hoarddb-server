package cluster

import (
	"strconv"
)

// CheckAlterRF is the one rule of a change of database's replication factor to rf, applied by the
// state machine at apply time and by the node before it proposes (for the same text). Raise only (owner
// ruling 2026-11-23): a lower factor is refused, an equal one is accepted and changes nothing. A raise
// is refused for a memory or a buffered database above one copy; below 3 voters; above the active data members
// (conventions section 4: active, not a witness); while any member is down or leaving, or joining with a committed SEEDED bit on a database at replication factor 2 or more (a joiner that holds no such pair does not block it: BUG-0933); and
// while a copy of the factor in force still lacks its committed SEEDED bit. A refusal changes nothing.
func CheckAlterRF(state ClusterState, database Database, rf int) error {
	current := int(database.RF)
	switch {
	case rf == current:
		return nil
	case rf < current:
		return &Error{Code: CodeInvalidArgument, Message: CodeInvalidArgument.Text(CondAlterLowering, map[string]string{
			"db": database.Name, "rf": strconv.Itoa(current)})}
	case database.Storage == StorageMemory && rf > 1:
		return &Error{Code: CodeInvalidArgument, Message: MemoryRFRefusal}
	case database.Durability == DurabilityBuffered:
		return &Error{Code: CodeInvalidArgument, Message: BufferedRaiseRefusal(database.Name, rf)}
	}
	activeData := 0
	for _, member := range state.Members {
		if member.State == MemberActive && !member.Witness {
			activeData++
		}
	}
	args := map[string]string{"db": database.Name, "rf": strconv.Itoa(rf), "n": strconv.Itoa(rf), "v": strconv.Itoa(len(state.Voters)), "d": strconv.Itoa(activeData)}
	if len(state.Voters) < 3 {
		return &Error{Code: CodeRFUnsupported, Message: CodeRFUnsupported.Text(CondRFUnsupportedAlterVoters, args)}
	}
	if rf > activeData {
		return &Error{Code: CodeRFUnsupported, Message: CodeRFUnsupported.Text(CondRFUnsupportedAlterData, args)}
	}
	for _, member := range state.Members {
		switch member.State {
		case MemberDown, MemberLeaving:
		case MemberJoining:
			// A joiner that holds no pairs of a database at replication factor 2 or more is not a copy of
			// anything, so a raise cannot make it the owner of data it lacks; it is also the member
			// that a database at replication factor 1 holds back (BUG-0933), and the raise is its way
			// out. A joiner that already holds pairs is still refused.
			if !holdsPairs(state, member.ID) {
				continue
			}
		default:
			continue
		}
		args["node"], args["state"] = member.ID, member.State.String()
		return &Error{Code: CodeUnavailable, Message: CodeUnavailable.Text(CondAlterMemberNotActive, args)}
	}
	if ready, total := CopiesReady(state, database); ready < total {
		args["rf"], args["missing"], args["total"] = strconv.Itoa(current), strconv.Itoa(total-ready), strconv.Itoa(total)
		return &Error{Code: CodeUnavailable, Message: CodeUnavailable.Text(CondAlterStillCopying, args)}
	}
	return nil
}

// holdsPairs says whether member holds data it could have pulled: a committed SEEDED bit for a database
// at replication factor 2 or more. At replication factor 1 the join machinery moves no pair to a
// joiner (a joiner is held, not seeded, while any such database exists), so a bit there is the empty
// pair a joiner reports for a database it found no data for, and counts for nothing.
func holdsPairs(state ClusterState, member string) bool {
	// First occurrence per id, the one a linear search would find. Built only once a row of the member
	// exists, so a member with no rows costs nothing.
	var rfByID map[int64]int
	for _, row := range state.SeedBitmaps {
		if row.Node != member {
			continue
		}
		if rfByID == nil {
			rfByID = make(map[int64]int, len(state.Databases))
			for _, database := range state.Databases {
				if _, seen := rfByID[database.ID]; !seen {
					rfByID[database.ID] = int(database.RF)
				}
			}
		}
		if rf, found := rfByID[row.DBID]; !found || rf < 2 {
			continue
		}
		for _, b := range row.Bits {
			if b != 0 {
				return true
			}
		}
	}
	return false
}

// CopiesReady counts the slot copies of database that hold their committed SEEDED bit, out of every
// slot copy of its committed factor. The refusal above and the progress line of describe database are
// the two readers. A bit is a report, not proof that the copy holds the data: a bit can lag a finished
// seed (the count is then low), and a bit can outlive a range that was emptied before its RETIRE was
// committed (the count is then high). Nothing may read a set bit as proof that a copy holds
// acknowledged data, or delete on it.
func CopiesReady(state ClusterState, database Database) (ready, total int) {
	return CopiesReadyOn(state, database, BuildTable(state))
}

// CopiesReadyOn is CopiesReady over a slot table the caller already holds for state (the topology
// caches one per state_seq), so a reader that asks often does not rank 8192 slots each time.
func CopiesReadyOn(state ClusterState, database Database, table *SlotTable) (ready, total int) {
	rows := make(map[string][]byte, len(state.Members))
	for _, row := range state.SeedBitmaps {
		if row.DBID == database.ID {
			rows[row.Node] = row.Bits
		}
	}
	for slot := range uint16(tableSlots) {
		table.ForEachCopy(slot, int(database.RF), func(id string) {
			total++
			if bits := rows[id]; len(bits) == seedBitmapBytes && bits[slot/8]&(1<<(slot%8)) != 0 {
				ready++
			}
		})
	}
	return ready, total
}

// CopiesShownReady is the copy progress `describe database` shows, and only that: never a gate. A
// database at one copy that no member has reported a row for is shown with every copy ready, because
// at one copy the join machinery moves no pair (holdsPairs), so each slot's single copy is the one the
// create placed (BUG-1090). The gates keep CopiesReady's strict count: a raise read through this
// shortcut before the first report would let the new copy write itself ready and empty while the
// owner's data had not been reported, and lose the writes of that window.
func CopiesShownReady(state ClusterState, database Database, table *SlotTable) (ready, total int) {
	ready, total = CopiesReadyOn(state, database, table)
	if database.RF != 1 || ready == total {
		return ready, total
	}
	for _, row := range state.SeedBitmaps {
		if row.DBID == database.ID {
			return ready, total
		}
	}
	return total, total
}

// CheckCreateRF1 refuses creating a database that keeps one copy (replication factor 1, explicit or
// defaulted, and every memory database) while a joining member holds pairs: the database would hold the
// joiner's activation (this build cannot hand the only copy of a slot to a joining node), and the raise
// that would release it is refused for the same joiner, so each refusal would point at the other.
// The state machine applies it at create time and the node before it proposes, for the same text.
func CheckCreateRF1(state ClusterState, name string, rf int, storage byte) error {
	if rf != 1 {
		return nil
	}
	for _, member := range state.Members {
		if member.State != MemberJoining || member.Witness || !holdsPairs(state, member.ID) {
			continue
		}
		cond := CondCreateRF1JoinerHoldsPairs
		if storage == StorageMemory {
			cond = CondCreateMemoryJoinerHoldsPairs
		}
		return &Error{Code: CodeUnavailable, Message: CodeUnavailable.Text(cond, map[string]string{"db": name, "node": member.ID})}
	}
	return nil
}
