package cluster

import (
	"fmt"
	"strings"
)

// CatchUp is what a member says about its own copies in describe_node (BUG-1046): four node-wide
// aggregates, nothing per pair, database or bucket.
type CatchUp struct {
	// PairsBehind is how many pairs this node copies are not yet proven current with their owners:
	// after a restart every one of them, until its catch-up has run.
	PairsBehind int64
	// Held is how many pairs this node owns are held until it has caught up to their copies.
	Held int64
	// Seeding is how many pairs are still being copied to this node.
	Seeding int64
	// Checked says the node has looked at its copies since it started. Until then the three
	// counts say nothing, and 0 is not "caught up".
	Checked bool
}

// CaughtUp reports whether the member holds everything the others acknowledged for its pairs, as
// far as it can tell: stopping another node is safe only when this is true on every member.
func (c CatchUp) CaughtUp() bool {
	return c.Checked && c.PairsBehind == 0 && c.Held == 0 && c.Seeding == 0
}

// catchUpNotSafe is the sentence 'status' adds while a member is not caught up: the risk, then the fix.
const catchUpNotSafe = "Stopping another node now can lose writes acknowledged with one copy; wait until this reads 0 pairs behind (run 'status' again)"

// CatchUpStatus words a member's catch-up state for the Catch-up line of 'status': "0 pairs
// behind" when it is caught up, otherwise what is still missing and that stopping another node is
// not safe yet.
func CatchUpStatus(c CatchUp) string {
	if c.CaughtUp() {
		return "0 pairs behind"
	}
	var missing []string
	if !c.Checked {
		missing = append(missing, "this node has not checked its copies since it started")
	}
	if c.PairsBehind > 0 {
		missing = append(missing, countedPairs(c.PairsBehind, "pair of this node's copies is behind its owner", "pairs of this node's copies are behind their owners"))
	}
	if c.Held > 0 {
		missing = append(missing, countedPairs(c.Held, "pair this node owns is held until it has caught up to its copies", "pairs this node owns are held until it has caught up to their copies"))
	}
	if c.Seeding > 0 {
		missing = append(missing, countedPairs(c.Seeding, "pair is still being copied to this node (run 'status seeding')", "pairs are still being copied to this node (run 'status seeding')"))
	}
	return strings.Join(missing, "; ") + ". " + catchUpNotSafe
}

func countedPairs(count int64, one, many string) string {
	if count == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", count, many)
}
