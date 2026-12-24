package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1275Case is one restart of N, the member a replica-less pair came back to. S stood in for N
// while it was joining (epoch 1) and N is active again at epoch 2. N's process then restarts and
// its handoff is fed both epochs from the log, and the last state committed at epoch 2.
type bug1275Case struct {
	// atMove are the members whose SEEDED bit was set when epoch 2 committed, and now the ones
	// whose bit is set in the latest state.
	atMove, now []string
	// firstLife says N's process did not restart.
	firstLife bool
	// silent says S does not answer; otherwise S answers in state answer.
	silent bool
	answer uint8
	// ownNotReady and ownDeferred are the two states in which N's own record vouches for nothing.
	ownNotReady, ownDeferred bool
	// holdFacts runs N at the cluster level of the hold facts, the one every cluster of this build
	// uses; otherwise N runs below it.
	holdFacts bool
}

// bug1275Own is the position of N's own record: what it held when it opened the pair in its
// former life, before S deleted its copy.
var bug1275Own = cluster.Position{Epoch: 1, Seq: 9}

func (c bug1275Case) node(t *testing.T) (*u33Node, uint16) {
	t.Helper()
	joining := u33State(1, 1, []cluster.Member{u33Member("S", cluster.MemberActive), u33Member("X", cluster.MemberActive), u33Member("N", cluster.MemberJoining)})
	active := u33State(2, 1, u33Active("S", "X", "N"))
	slot := u33Moved(t, joining, active, 1, "S", "N")[0]
	joining.SeedBitmaps = bug0834Seeded(t, slot, c.atMove...)
	active.SeedBitmaps = bug0834Seeded(t, slot, c.atMove...)
	latest := u33State(2, 1, u33Active("S", "X", "N"))
	latest.StateSeq = 3
	latest.SeedBitmaps = bug0834Seeded(t, slot, c.now...)

	node := newU33Node("N")
	if c.holdFacts {
		node = owedNode("N")
	}
	node.h.cfg.Restarted = !c.firstLife
	node.h.cfg.Ready = func(uint16, uint64) bool { return !c.ownNotReady }
	node.h.cfg.Deferred = func(uint16, uint64) bool { return c.ownDeferred }
	u33SetApplied(node.pairs, slot, u33DB, bug1275Own)
	for _, state := range []cluster.ClusterState{joining, active, latest} {
		node.h.OnEpoch(state)
	}
	u33Stopped(t, node, "S", 2, slot)
	if c.silent {
		node.link.silent["S"] = true
	} else {
		node.link.replies["S"] = PositionReply{State: c.answer}
	}
	return node, slot
}

// TestARestartedOwnerOpensAPairItsStandInRetired is BUG-1275: S's SEEDED bit was set when the pair
// moved and a RETIRE cleared it in the same epoch, which commits only after N attested a ready
// record that covers everything S held. S has no record left to answer with, so N's own record
// answers for it. Without the fix the pair waits for S until the ring epoch next moves.
func TestARestartedOwnerOpensAPairItsStandInRetired(t *testing.T) {
	for name, holdFacts := range map[string]bool{"below the hold facts level": false, "at the hold facts level": true} {
		t.Run(name, func(t *testing.T) {
			node, slot := bug1275Case{atMove: []string{"N", "S"}, now: []string{"N"}, answer: PositionStateSeeding, holdFacts: holdFacts}.node(t)
			target, err := node.h.Target(context.Background(), slot, u33DB, 1)
			if err != nil {
				t.Fatalf("no target although S's RETIRE committed at the epoch of the move: %v", err)
			}
			if target != bug1275Own {
				t.Fatalf("target %s, want the position of N's own record, %s", target, bug1275Own)
			}
			if node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair is marked degraded although nothing S held is missing")
			}
			for range barrierSlots/handoffAdvancePerTick + 1 {
				_ = node.h.Tick(context.Background()) // other pairs of the ring have no bits here and stay held
			}
			if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
				t.Fatalf("the pair is still held (flags %05b)", flags)
			}
		})
	}
}

// TestARestartedOwnerStaysHeldWithoutProofThatItsStandInRetired is the unsafe side of BUG-1275: a
// stand-in that answers with no ready record may still hold, or be about to hold, writes N never
// saw. Each case lacks one part of the proof, and the pair must stay held with no target.
func TestARestartedOwnerStaysHeldWithoutProofThatItsStandInRetired(t *testing.T) {
	both, own := []string{"N", "S"}, []string{"N"}
	for name, c := range map[string]bug1275Case{
		"the stand-in's bit is still set":                    {atMove: both, now: both, answer: PositionStateSeeding},
		"the stand-in is deleting and its RETIRE is not in":  {atMove: both, now: both, answer: PositionStateRetiring},
		"the stand-in never reported the pair, so no RETIRE": {atMove: own, now: own, answer: PositionStateSeeding},
		"the stand-in reported the pair only after the move": {atMove: own, now: both, answer: PositionStateSeeding},
		"the stand-in does not answer":                       {atMove: both, now: own, silent: true},
		"this node's own record is not ready":                {atMove: both, now: own, answer: PositionStateSeeding, ownNotReady: true},
		"this node's own log tail is not replayed":           {atMove: both, now: own, answer: PositionStateSeeding, ownDeferred: true},
		"this process did not restart":                       {atMove: both, now: own, answer: PositionStateSeeding, firstLife: true},
	} {
		for level, holdFacts := range map[string]bool{"below the hold facts level": false, "at the hold facts level": true} {
			c.holdFacts = holdFacts
			t.Run(name+", "+level, func(t *testing.T) {
				node, slot := c.node(t)
				if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
					t.Fatalf("the pair took target %s without proof that S holds nothing N lacks", target)
				}
				for range barrierSlots/handoffAdvancePerTick + 1 {
					_ = node.h.Tick(context.Background())
				}
				if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
					t.Fatalf("the pair opened (flags %05b)", flags)
				}
			})
		}
	}
}

// TestARetiredStandInDoesNotExcuseAnotherHolder: S retired, but X still has its committed bit for
// the pair, so X's position is still asked for and raises the target above N's own record.
func TestARetiredStandInDoesNotExcuseAnotherHolder(t *testing.T) {
	node, slot := bug1275Case{atMove: []string{"N", "S", "X"}, now: []string{"N", "X"}, answer: PositionStateSeeding}.node(t)
	held := cluster.Position{Epoch: 1, Seq: 12}
	node.link.replies["X"] = PositionReply{State: PositionStateRetired, AppliedPos: held}
	target, err := node.h.Target(context.Background(), slot, u33DB, 1)
	if err != nil || target != held {
		t.Fatalf("target %s, error %v; want X's %s", target, err, held)
	}
}

// TestARetiredCopyAtTwoCopiesIsNotAnsweredFor: at replication factor 2 the pair has another old
// copy, and it is that copy's answer the quorum needs. S's committed RETIRE lets nobody answer in
// its place, so with X not ready either the pair stays held as before.
func TestARetiredCopyAtTwoCopiesIsNotAnsweredFor(t *testing.T) {
	joining := u33State(1, 2, []cluster.Member{u33Member("S", cluster.MemberActive), u33Member("X", cluster.MemberActive), u33Member("N", cluster.MemberJoining)})
	active := u33State(2, 2, u33Active("S", "X", "N"))
	slot := u33Moved(t, joining, active, 2, "S", "N")[0]
	joining.SeedBitmaps, active.SeedBitmaps = bug0834Seeded(t, slot, "N", "S"), bug0834Seeded(t, slot, "N", "S")
	latest := u33State(2, 2, u33Active("S", "X", "N"))
	latest.StateSeq, latest.SeedBitmaps = 3, bug0834Seeded(t, slot, "N")

	node := newU33Node("N")
	node.h.cfg.Restarted = true
	u33SetApplied(node.pairs, slot, u33DB, bug1275Own)
	for _, state := range []cluster.ClusterState{joining, active, latest} {
		node.h.OnEpoch(state)
	}
	u33Stopped(t, node, "S", 2, slot)
	node.link.replies["S"] = PositionReply{State: PositionStateSeeding}
	node.link.replies["X"] = PositionReply{State: PositionStateSeeding}
	if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
		t.Fatalf("the pair took target %s although neither old copy gave a position", target)
	}
}
