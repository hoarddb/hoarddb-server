package wire

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
)

// The walk of the armed log cut (BUG-0829). A quiet pair's records are
// removed from this node's log, so before the first removal the node asks every other member of the copy
// set of every pair it sampled whether that member holds the pair at or above the position sampled here.
// A copy that is behind on a pair this node cut past would have no log to be repaired from.
//
// Cost: nothing at rest. For one attempt, a two-byte slot per sampled pair in one database's per-member
// lists, and one message per database and other member, stopped at the first refusal and by a deadline for
// the whole walk. Nothing is per bucket.

const (
	cutWalkMessageTimeout = 2 * time.Second  // one POSITION_BATCH_QUERY
	cutWalkAttemptTimeout = 30 * time.Second // the whole walk of one attempt
)

// The rules of a walkRefusal.
const (
	walkMemberDown = iota + 1
	walkNoAnswer
	walkNotReady
	walkBehind
	walkUnknownDatabase
	walkOutOfTime
)

// walkRefusal is the first thing that stopped a walk. The walk never collects a second one.
type walkRefusal struct {
	rule   int // walkMemberDown to walkOutOfTime
	node   string
	db     uint64
	slot   uint16
	state  uint8            // the entry's state, for walkNotReady
	theirs cluster.Position // the copy's position, for walkBehind
	ours   cluster.Position // the sampled position of this node, for walkBehind
	err    error            // for walkNoAnswer
	// dropped is set for walkUnknownDatabase when the database's id was given out before: its row is
	// gone because the database was dropped, not because this node is behind.
	dropped bool
	bound   time.Duration // the walk's whole bound, for walkOutOfTime
}

// key is the stop key of the refusal's rule, a class with no node, database or slot in it.
func (r *walkRefusal) key() string {
	switch r.rule {
	case walkMemberDown:
		return stopWalkDown
	case walkNoAnswer:
		return stopWalkSilent
	case walkNotReady:
		return stopWalkNotReady
	case walkBehind:
		return stopWalkBehind
	case walkUnknownDatabase:
		return stopWalkUnknownDB
	}
	return stopWalkOutOfTime
}

// walkStats is what one walk cost, for the done line.
type walkStats struct {
	messages   int
	positions  int
	took       time.Duration
	skippedRF1 int // sampled pairs of databases that keep one copy
}

// walkCopies asks every other member of the copy set of every sampled pair of a replicated database, owned by
// this node or not, for its position, one POSITION_BATCH_QUERY per database and member on peer.LaneLogCut, and
// returns the first refusal: a member committed down, no answer inside its deadline, an entry that is not
// ready, a ready entry below the sampled position, a database with no committed row, or the whole-attempt
// deadline. It fails closed: nothing that cannot be asked is passed over. nil means every copy answered ready,
// at or above. It holds no lock, and keeps one database's slot lists at a time.
//
// It must not be built on Node.visitCopies or Node.copiesOf: both leave out a member committed down and return
// nothing for a database with no row, which is right for sending and wrong for a proof.
func (n *Node) walkCopies(ctx context.Context, sample cutSample) (*walkRefusal, walkStats) {
	started := time.Now()
	var stats walkStats
	ctx, cancel := context.WithTimeout(ctx, n.cut.walkAttempt)
	defer cancel()

	pairs := slices.Clone(sample.pairs)
	slices.SortFunc(pairs, func(a, b sampledPair) int { return cmp.Or(cmp.Compare(a.db, b.db), cmp.Compare(a.slot, b.slot)) })
	var refusal *walkRefusal
	for len(pairs) > 0 && refusal == nil {
		db := pairs[0].db
		end := 1
		for end < len(pairs) && pairs[end].db == db {
			end++
		}
		refusal = n.walkDatabase(ctx, db, pairs[:end], &stats)
		pairs = pairs[end:]
	}
	stats.took = time.Since(started)
	return refusal, stats
}

// walkDatabase is walkCopies for the sampled pairs of one database, which are sorted by slot.
func (n *Node) walkDatabase(ctx context.Context, db uint64, pairs []sampledPair, stats *walkStats) *walkRefusal {
	// The factor and the table are read once, from one committed state, when this database is asked.
	info, table, known := n.topology.copySets(db)
	if !known {
		return &walkRefusal{rule: walkUnknownDatabase, db: db, slot: pairs[0].slot, dropped: int64(db) < n.raft.State().NextDatabaseID}
	}
	if info.RF <= 1 {
		stats.skippedRF1 += len(pairs)
		return nil
	}
	asked := map[string][]uint16{}
	for _, pair := range pairs {
		for _, member := range table.Copies(pair.slot, info.RF) {
			if member.ID == n.cfg.NodeID {
				continue
			}
			if member.State == cluster.MemberDown {
				return &walkRefusal{rule: walkMemberDown, node: member.ID, db: db, slot: pair.slot}
			}
			asked[member.ID] = append(asked[member.ID], pair.slot)
		}
	}
	members := make([]string, 0, len(asked))
	for id := range asked {
		members = append(members, id)
	}
	slices.Sort(members)
	for _, member := range members {
		slots := asked[member]
		entries, err := n.askCopy(ctx, member, db, slots)
		stats.messages++
		if err == nil {
			err = matchPositionBatch(slots, entries)
		}
		if err != nil {
			// A read that timed out on the walk's own deadline can return before the context reports it: the
			// connection's deadline and the context's are the same instant. The clock decides, so the refusal
			// names the walk's bound and not one member that answered every earlier question.
			if deadline, bounded := ctx.Deadline(); ctx.Err() != nil || bounded && !time.Now().Before(deadline) {
				return &walkRefusal{rule: walkOutOfTime, node: member, db: db, bound: n.cut.walkAttempt}
			}
			return &walkRefusal{rule: walkNoAnswer, node: member, db: db, err: err}
		}
		stats.positions += len(entries)
		for _, entry := range entries {
			if entry.State != PositionStateReady {
				return &walkRefusal{rule: walkNotReady, node: member, db: db, slot: entry.Slot, state: entry.State}
			}
			// The position sampled under the pair's lock, never one read again: a copy passes it within its
			// ordinary lag, where the position this node has now would refuse every busy pair for ever.
			at, _ := slices.BinarySearchFunc(pairs, entry.Slot, func(pair sampledPair, slot uint16) int { return cmp.Compare(pair.slot, slot) })
			if ours := pairs[at].applied; entry.AppliedPos.Less(ours) {
				return &walkRefusal{rule: walkBehind, node: member, db: db, slot: entry.Slot, theirs: entry.AppliedPos, ours: ours}
			}
		}
	}
	return nil
}

// errNoCutWalkLink is the answer of a node that has no peer network and yet finds another member in a copy set.
var errNoCutWalkLink = errors.New("this node has no connection to other members")

// askCopy is one question of the walk, bounded by the message deadline.
func (n *Node) askCopy(ctx context.Context, member string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	if n.cl == nil {
		return nil, errNoCutWalkLink
	}
	ctx, cancel := context.WithTimeout(ctx, n.cut.walkMessage)
	defer cancel()
	return n.cl.cutWalk.QueryPositionsOn(ctx, member, peer.LaneLogCut, db, slots)
}

// SetLogCutWalkBoundsForTest lowers the walk's deadlines, one message and the whole walk, so a test of a
// member that never answers does not take 30 seconds. It is a test seam and production code must not call
// it; call it while no attempt runs.
func (n *Node) SetLogCutWalkBoundsForTest(message, attempt time.Duration) {
	n.cut.walkMessage, n.cut.walkAttempt = message, attempt
}

// StoppingForTest is closed once this node has begun to close (Close or CloseAbruptly). A test that parks
// an attempt of the log cut and kills the node releases the attempt only after it, so the attempt stops at
// its next check as it would under a real kill, instead of finishing first.
func (n *Node) StoppingForTest() <-chan struct{} { return n.stopCtx.Done() }

// LogCutWalkForTest samples the held pairs and walks their copies as an attempt does, and returns the walk's
// refusal, or "" when every copy answered ready at or above this node. It removes nothing and syncs nothing. A
// test that parks an attempt before its sample waits on it: no other answer of the node says that the copies
// a replacement seeded have read this node's log, and the parked attempt's walk refuses until they have.
func (n *Node) LogCutWalkForTest(ctx context.Context) string {
	refusal, _ := n.walkCopies(ctx, n.sampleLogCut())
	if refusal == nil {
		return ""
	}
	return refusal.text(n.databaseLabel)
}

// SetLogCutHookForTest runs fn at each stage of every attempt of the log cut in this process, on the
// attempt's goroutine with no lock held, with the node's id and the stage's name ("checked", "locked",
// "sampled", "walked", "synced", "removed"). It is a test seam for the tests in other packages and production code
// must not call it; set it before the attempt starts.
func SetLogCutHookForTest(fn func(nodeID string, stage string)) (restore func()) {
	hook := func(n *Node, stage cutStage) { fn(n.cfg.NodeID, string(stage)) }
	previous := atLogCut.Swap(&hook)
	return func() { atLogCut.Store(previous) }
}
