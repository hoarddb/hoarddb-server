package wire

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// MembershipFacts is the cluster's membership as an operator needs it (admission spec 4.10): the
// voters and how many are alive, the highest replication factor a database declares, the copy set
// that factor gets from the ranked members, how many of that copy set are in sync, how many more
// failures the cluster takes before writes stop, and the statement that brings each down or dead
// member back. It is empty on a node that holds no cluster state.
//
// Everything is read from the committed state the caller passes, so "alive" and "in sync" are the
// committed member states (a member is not alive from the commit that marks it down), not the live
// replication streams; "in sync" is the worst slot's count, the one whose copy set names every
// down member. Writes stop when fewer than a majority of the Raft configuration's voters answers,
// because no member can then renew its lease; the committed rows say that only up to a point (a
// voter marked down or dead may still answer), which the last margin branch words.
//
// That makes the line stale exactly when it matters: marking a member down is itself a commit, so
// once a majority of the voters is gone the last failures are never committed and the counts stay
// where they were. The margin also counts voters only, beside a sentence about copies, and a
// write is never refused for want of copies (it answers applied_degraded). The text says both in
// one sentence, on every line, so no operator reads the margin as live or as a count of copies.
//
// Cost: one pass over the members and one over the databases per health request, over
// the slices the applied state holds (the view copies none of it); the text is the only
// allocation. While a member is joining, the sentence about it also counts its pairs ready: that
// reads the view's shared SeedBitmaps (never a state copy), costs one placement lookup per slot
// and replication factor plus one bit test per held pair (about 40 ms at 1,000 databases), and is
// kept for the one state_seq it was read at (joinerProgressCache). Nothing per bucket, no metric.
func MembershipFacts(state cluster.MembershipView) string {
	return membershipFactsWith(state, nil)
}

// membershipFactsWith is MembershipFacts with the pairs-ready count of each joining member, which
// the caller reads from the committed seed bits on demand (the view carries no bitmap). A nil
// progress leaves the joining sentence without a count.
func membershipFactsWith(state cluster.MembershipView, progress func(id string) joinerGap) string {
	if len(state.Members) == 0 {
		return ""
	}
	var ranked, rankedDown, witnesses, alive int
	var lost, joining []cluster.Member
	for _, member := range state.Members {
		// A removed member is gone for every count, and has no statement that brings it back in
		// place: it returns only as a new registration.
		gone := member.State == cluster.MemberDown || member.State == cluster.MemberDead || member.State == cluster.MemberRemoved
		if gone && member.State != cluster.MemberRemoved {
			lost = append(lost, member)
		}
		if member.State == cluster.MemberJoining && !member.Witness {
			joining = append(joining, member)
		}
		if slices.Contains(state.Voters, member.ID) && !gone {
			alive++
		}
		switch {
		case member.Witness:
			if !gone {
				witnesses++
			}
		case member.State == cluster.MemberDown:
			ranked++
			rankedDown++
		case member.State == cluster.MemberActive || member.State == cluster.MemberLeaving:
			ranked++
		}
	}
	voters := len(state.Voters)
	var text strings.Builder
	fmt.Fprintf(&text, "%s, %d alive.", voterCount(voters), alive)
	declared := 0
	for _, database := range state.Databases {
		declared = max(declared, int(database.RF))
	}
	if declared > 0 {
		copySet := min(declared, ranked)
		fmt.Fprintf(&text, " Declared RF %d, copy set %d, in sync %d.", declared, copySet, copySet-min(rankedDown, copySet))
	}
	switch margin := alive - (voters/2 + 1); {
	case margin < 0:
		// Not "writes are stopped": only a majority of the Raft configuration commits anything, so
		// the commit that brought the count this low was acknowledged by a voter whose row said down
		// or dead already (a dead voter that runs keeps its vote), and the leader's lease round
		// counts the same configuration.
		fmt.Fprintf(&text, " Fewer than %d of the %d voters are alive in the committed state: writes continue only while a voter marked down or dead still answers the leader.", voters/2+1, voters)
	case margin == 0:
		text.WriteString(" One more failure stops writes.")
	case margin == 1:
		text.WriteString(" Writes continue through 1 more failure.")
	default:
		fmt.Fprintf(&text, " Writes continue through %d more failures.", margin)
	}
	text.WriteString(" The margin counts voters (a write needs a majority of them and is never refused for want of copies) at the last committed state: " +
		"a failure after it is not counted, and none can be committed once a majority of the voters is unreachable.")
	if witnesses == 1 {
		text.WriteString(" 1 witness votes and holds no copy.")
	} else if witnesses > 1 {
		fmt.Fprintf(&text, " %d witnesses vote and hold no copy.", witnesses)
	}
	for _, member := range lost {
		returns := "start it and it returns by itself; if its ring directory is lost, start it on an empty one and run"
		if member.State == cluster.MemberDead {
			returns = "it does not return by itself. Move its ring directory aside (keep it), start it on an empty one and run"
		}
		reseed := "its slots reseed from the other copies"
		if slices.Contains(state.Voters, member.ID) {
			reseed += "; " + replaceMargin(voters-1, alive)
		}
		// The statement is spelled with placeholders, not verbs, so the CLI's grammar test reads it.
		text.WriteString(strings.NewReplacer("<node>", member.ID, "<addr>", member.DataAddr, "<state>", member.State.String(), "<returns>", returns, "<reseed>", reseed).Replace(
			" <node> is <state>: <returns> 'replace-node <node> --with <node>@<addr> --key-id <key id>' (<reseed>)."))
		// Offered only where the leader would not refuse it for the voter margin; the sole copies
		// are not looked at here, and a refusal for a loss names its own way forward.
		if removeAllowedByMargin(voters, declared, slices.Contains(state.Voters, member.ID)) {
			text.WriteString(strings.NewReplacer("<node>", member.ID).Replace(" If <node> is not coming back, run 'remove-node <node>' to take it out."))
		}
	}
	// A joining data member is what a replaced member is for the whole of its reseed, and a new
	// one until it has seeded: outside the copy set, which the counts above show and do not explain.
	for _, member := range joining {
		votes := "it does not vote"
		if slices.Contains(state.Voters, member.ID) {
			votes = "it votes"
		}
		count := ""
		if progress != nil {
			if gap := progress(member.ID); gap.Total > 0 {
				count = fmt.Sprintf(" (%d of %d pairs ready)", gap.Total-gap.Missing, gap.Total)
			}
		}
		text.WriteString(strings.NewReplacer("<node>", member.ID, "<votes>", votes, "<count>", count).Replace(
			" <node> is joining: <votes>, and it is a copy once it holds the pairs it owns<count>. Run 'status seeding' on <node> to follow it."))
	}
	if len(lost) > 0 && declared > 0 {
		fmt.Fprintf(&text, " Or run 'join <node>@<host:port>' to add a node and restore %d copies.", declared)
	}
	return text.String()
}

// voterCount is "1 voter" or "N voters".
func voterCount(voters int) string {
	if voters == 1 {
		return "1 voter"
	}
	return fmt.Sprintf("%d voters", voters)
}

// replaceMargin says what replacing one lost voter does to the vote. The dip is inside the one
// statement, not the length of the reseed: replace-node commits the row joining, takes the member
// out of the Raft configuration and adds it back as a nonvoter (Raft.ReenterAsJoiner, whose
// RemoveServer commits SET_VOTERS{voting: false}), admits it, and promotes it again
// (Raft.PromoteWithin in Node.completeJoin) before it answers. Between those two steps the
// cluster has voters voters, of which alive are alive (the lost member was not), and commits need
// a majority of those; the consequence is counted, not assumed. From the statement's answer the
// member votes, while it is still joining and pulling its pairs. A statement cut between the two
// steps leaves the member joining without a vote until replace-node is run again.
// removeAllowedByMargin reports whether remove-node's voter margin lets a member go: fewer than 3
// voters may remain only while no database keeps 2 or more copies (declared is the highest factor).
func removeAllowedByMargin(voters, declared int, votes bool) bool {
	if votes {
		voters--
	}
	return voters >= 3 || declared < 2
}

func replaceMargin(voters, alive int) string {
	between := fmt.Sprintf("the statement takes it out of the vote and promotes it again before it answers: %s, %d alive in between, ", voterCount(voters), alive)
	switch spare := alive - (voters/2 + 1); {
	case spare < 0:
		between += "so nothing commits then unless a voter marked down or dead still answers"
	case spare == 0:
		between += "so a failure in between stops commits until a voter returns"
	case spare == 1:
		between += "and commits continue through 1 more failure"
	default:
		between += fmt.Sprintf("and commits continue through %d more failures", spare)
	}
	return between + "; it votes while it reseeds"
}

// MembershipFacts is the cluster's membership facts from the state this node has applied; empty on
// a node that is not a cluster member.
func (n *Node) MembershipFacts() string {
	if n.cl == nil {
		return ""
	}
	return membershipFactsWith(n.raft.MembershipView(), n.joinerProgress)
}

// joinerProgress is the pairs-ready count of a joining member, read from the committed seed bits
// when asked (rule 11: nothing stored, no metric, never per bucket). The health answer asks on
// every probe, so the one count that costs O(slots x databases) is kept for the state_seq it
// was read at and recomputed only when a seed report or any other commit moves it.
func (n *Node) joinerProgress(id string) joinerGap {
	return n.progress.read(n.raft.StateSeq(), id, func() joinerGap { return activationGapOfView(n.raft.MembershipView(), id) })
}

// joinerProgressCache holds the pairs-ready counts read at one state_seq.
type joinerProgressCache struct {
	mu   sync.Mutex
	seq  int64
	gaps map[string]joinerGap
}

// read returns the count for id at seq, computing it once per seq.
func (c *joinerProgressCache) read(seq int64, id string, compute func() joinerGap) joinerGap {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gaps == nil || c.seq != seq {
		c.seq, c.gaps = seq, map[string]joinerGap{}
	}
	gap, cached := c.gaps[id]
	if !cached {
		gap = compute()
		c.gaps[id] = gap
	}
	return gap
}
