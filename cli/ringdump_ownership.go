package cli

import (
	"fmt"
	"slices"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringDumpOwnership is the committed set a slot's owner is a function of: the topology's epoch,
// every database's replication factor, and the state of every member the topology ranks (active,
// down or leaving). cluster/table.go:SlotTable.Owner reads exactly these through
// cluster/table.go:BuildTable, and cluster/fsm.go:ringProjection bumps the epoch exactly when the
// ranked set or a rank's kind (down, or an owner candidate) changes. The state sequence is not one
// of them: it moves on every committed command, including the ones that leave every owner where it
// was (a bucket create, a user change, a join), so comparing it aborts a run for nothing. A
// per-bucket replication factor is not one either: a bucket factor belongs to the legacy
// single-node layout, and every ring-mode ownership question (the scan mask, the read gate, the
// driver's routing) asks with the database's factor.
type ringDumpOwnership struct {
	epoch  int64
	copies map[string]int32
	states map[string]string
}

// ringDumpOwnershipOf records the ownership inputs of one committed view.
func ringDumpOwnershipOf(view *ring.Topology) ringDumpOwnership {
	ownership := ringDumpOwnership{
		epoch:  view.Epoch,
		copies: make(map[string]int32, len(view.Databases)),
		states: make(map[string]string, len(view.Members)),
	}
	for _, database := range view.Databases {
		ownership.copies[database.Name] = database.RF
	}
	for _, member := range view.Members {
		ownership.states[member.ID] = member.State
	}
	return ownership
}

// ringDumpOwnershipMoved is the refusal of a run whose ownership inputs moved between the view it
// opened at and now, and nil when they did not. scope is the run's --db list: a database outside
// it cannot place a document the run reads, so its factor changing is not a change. The sentence
// names the input that moved and tells the operator to run the command again.
func ringDumpOwnershipMoved(verb string, scope []string, was, now ringDumpOwnership) error {
	var moved string
	switch {
	case was.epoch != now.epoch:
		moved = fmt.Sprintf("epoch %d at the start, %d now", was.epoch, now.epoch)
	default:
		moved = ownershipMembersMoved(was.states, now.states)
		if moved == "" {
			moved = ownershipCopiesMoved(scope, was.copies, now.copies)
		}
	}
	if moved == "" {
		return nil
	}
	return &RingError{Exit: ExitUnavailable, Message: fmt.Sprintf(
		"the cluster's membership changed while the %s ran (%s), so a document whose owner moved could be read twice or not at all. Run the %s again when 'nodes' shows the same members on every node",
		verb, moved, verb)}
}

// ownershipMembersMoved names the first ranked member whose state moved or that left the ranking,
// or "" when every one of them is as it was.
func ownershipMembersMoved(was, now map[string]string) string {
	ids := make([]string, 0, len(was))
	for id := range was {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		state, ranked := now[id]
		if !ranked {
			return fmt.Sprintf("member %s was %s at the start and is not ranked now", terminalSafeText(id), terminalSafeText(was[id]))
		}
		if state != was[id] {
			return fmt.Sprintf("member %s was %s at the start and is %s now", terminalSafeText(id), terminalSafeText(was[id]), terminalSafeText(state))
		}
	}
	return ""
}

// ownershipCopiesMoved names the first database in scope whose replication factor moved, or ""
// when none did.
func ownershipCopiesMoved(scope []string, was, now map[string]int32) string {
	names := make([]string, 0, len(was))
	for name := range was {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if len(scope) > 0 && !slices.Contains(scope, name) {
			continue
		}
		copies, seen := now[name]
		if !seen || copies == was[name] {
			continue
		}
		return fmt.Sprintf("database %q changed from %d to %d copies", terminalSafeText(name), was[name], copies)
	}
	return ""
}
