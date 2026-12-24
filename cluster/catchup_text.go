package cluster

import (
	"fmt"
	"strings"
	"time"
)

// CatchUp is what a member says about its own copies in describe_node (BUG-1046): node-wide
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
	// Waiting is how many pairs this node owns wait for a down member that may hold writes it
	// has not read. Present only while above 0.
	Waiting int64
	// WaitingFor is the member those pairs wait for, empty when nothing waits.
	WaitingFor string
	// WaitingLeftMS is how long the wait for WaitingFor has left, in milliseconds.
	WaitingLeftMS int64
	// WaitingMembers lists each down member pairs wait for, with that member's pair count and
	// time left. It is present when pairs wait for more than one member, so status names every
	// member with its own count instead of reporting the total under the earliest deadline.
	WaitingMembers []WaitingMember
}

// WaitingMember is one down member that pairs this node owns wait for: how many pairs wait for
// it and how long its wait has left.
type WaitingMember struct {
	Member string
	Pairs  int64
	LeftMS int64
}

// CaughtUp reports whether the member holds everything the others acknowledged for its pairs, as
// far as it can tell: stopping another node is safe only when this is true on every member.
func (c CatchUp) CaughtUp() bool {
	return c.Checked && c.PairsBehind == 0 && c.Held == 0 && c.Seeding == 0 && c.Waiting == 0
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
	if c.Waiting > 0 {
		if len(c.WaitingMembers) > 1 {
			clauses := make([]string, len(c.WaitingMembers))
			for i, wait := range c.WaitingMembers {
				left := time.Duration(max(wait.LeftMS, 0)) * time.Millisecond
				clauses[i] = waitingForDownMember(wait.Pairs, wait.Member, left.String())
			}
			missing = append(missing, strings.Join(clauses, "; "))
		} else {
			left := time.Duration(max(c.WaitingLeftMS, 0)) * time.Millisecond
			missing = append(missing, waitingForDownMember(c.Waiting, c.WaitingFor, left.String()))
		}
	}
	if c.Seeding > 0 {
		missing = append(missing, countedPairs(c.Seeding, "pair is still being copied to this node (run 'status seeding')", "pairs are still being copied to this node (run 'status seeding')"))
	}
	return strings.Join(missing, "; ") + ". " + catchUpNotSafe
}

// waitingForDownMember is the status line of a wait: the pairs this node owns wait for a
// down member and open when it is back or without it at its deadline.
func waitingForDownMember(count int64, member, left string) string {
	if count == 1 {
		return fmt.Sprintf("1 pair this node owns waits for %s, which is down: it opens when %s is back, or without it in %s", member, member, left)
	}
	return fmt.Sprintf("%d pairs this node owns wait for %s, which is down: they open when %s is back, or without it in %s", count, member, member, left)
}

func countedPairs(count int64, one, many string) string {
	if count == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", count, many)
}
