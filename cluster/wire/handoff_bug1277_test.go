package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// restartedReturn is BUG-1277's scene at replication factor 2. V was down at epoch 2 while M ordered
// alone, is back at epoch 3, and M is committed down again at epoch 4. V never read M. The first state
// V's new process is fed is back: a Raft snapshot was taken after the return, so no replayed epoch
// opens the holds of the return again.
type restartedReturn struct {
	slot       uint16
	back, gone cluster.ClusterState
	own        cluster.Position
}

func newRestartedReturn(t *testing.T) restartedReturn {
	t.Helper()
	at := func(epoch, vSince int64, mState cluster.MemberState, mDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, vSince, 0),
			owedRow("M", mState, 1, 1, mDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	slot := owedRankedSlot(t, []cluster.ClusterState{at(1, 1, cluster.MemberActive, 0)}, [][]string{{"V", "M"}})
	return restartedReturn{
		slot: slot,
		back: owedSeed(t, at(3, 3, cluster.MemberActive, 0), slot, "V", "M"),
		gone: owedSeed(t, at(4, 3, cluster.MemberDown, 4), slot, "V", "M"),
		own:  cluster.Position{Epoch: 1, Seq: 5},
	}
}

// boot is a new process of V over a disk that holds covered epoch 1 and the pair at own.
func (r restartedReturn) boot(facts HoldFacts) (*u33Node, *fakeHoldFactsStore) {
	node, store := owedFactsNode("V", facts)
	cfg := node.h.cfg
	cfg.Restarted = true
	node.h = NewHandoff(cfg)
	u33SetApplied(node.pairs, r.slot, u33DB, r.own)
	return node, store
}

// TestARestartAfterAReturnDoesNotCoverPairsNothingTouched is BUG-1277: a restarted node that was away
// since its covered epoch has an owned pair no hold was opened for, so "nothing is held" is no proof it
// read the member that ordered meanwhile. The covered epoch must not rise past its own return, or the
// restart hold of that pair vouches with a record that lacks what M acknowledged.
func TestARestartAfterAReturnDoesNotCoverPairsNothingTouched(t *testing.T) {
	scene := newRestartedReturn(t)
	node, store := scene.boot(HoldFacts{CoveredEpoch: 1})
	owedFeed(node, scene.back)
	raised := raiseCovered(t, node.h, coveredReading{FirstPassDone: true})
	if raised || store.facts.CoveredEpoch != 1 || node.h.CaughtUpSince() {
		t.Errorf("a node back since epoch 3 whose pairs nobody touched since its restart counts as caught up: covered epoch %d (want 1), caught up %v",
			store.facts.CoveredEpoch, node.h.CaughtUpSince())
	}
	owedFeed(node, scene.gone)
	if held, decided := node.h.RestartHold(scene.slot, u33DB, 2, 4); !held || !decided {
		t.Fatalf("RestartHold = held %v decided %v, want held", held, decided)
	}
	wantHeldFor(t, node, scene.slot, 4, "M", "M ordered alone while V was down, V never read it, and it is only committed down")
}

// TestAPromotedCopyWithAnUnclosedGapDoesNotVouch is BUG-1278: a copy that was caught up once and then
// refused a pushed record for a gap knows its record is short. Promoted when its owner goes down, it
// must wait for the owner and not open on that record. The Handoff runs over the real Replicator: the
// condition was tested only against facts a test filled in, and nothing in production reported them.
func TestAPromotedCopyWithAnUnclosedGapDoesNotVouch(t *testing.T) {
	at := func(epoch int64, pState cluster.MemberState, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("P", pState, 1, 1, pDown),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := at(1, cluster.MemberActive, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"P", "V"}})
	first = owedSeed(t, first, slot, "P", "V")
	gone := owedSeed(t, at(2, cluster.MemberDown, 2), slot, "P", "V")
	key := pairKey{slot, u33DB}
	own := cluster.Position{Epoch: 1, Seq: 4}

	promoted := func(t *testing.T, before func(rep *Replicator)) *u33Node {
		t.Helper()
		node, _ := owedFactsNode("V", HoldFacts{})
		rep := newU32Node(t, "V", nil).rep
		cfg := node.h.cfg
		cfg.CatchUp = rep
		node.h = NewHandoff(cfg)
		u33SetApplied(node.pairs, slot, u33DB, own)
		owedFeed(node, first)
		if !raiseCovered(t, node.h, coveredReading{FirstPassDone: true}) {
			t.Fatal("precondition: the copy was not caught up once")
		}
		before(rep)
		owedFeed(node, gone)
		return node
	}
	gap := func(t *testing.T, rep *Replicator) {
		t.Helper()
		ack, applied, err := rep.ackFor(key, applyOutcome{verdict: verdictGap, applied: own})
		if err != nil || applied || ack.Outcome != AckRefused {
			t.Fatalf("a gap answered ack %+v applied %v err %v, want refused", ack, applied, err)
		}
	}

	t.Run("no gap opens as an ordinary failover", func(t *testing.T) {
		node := promoted(t, func(*Replicator) {})
		if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err != nil || target != own {
			t.Fatalf("target %s err %v, want %s: nothing says the copy missed a push", target, err, own)
		}
	})
	t.Run("an unclosed gap waits for the owner", func(t *testing.T) {
		node := promoted(t, func(rep *Replicator) { gap(t, rep) })
		wantHeldFor(t, node, slot, 1, "P", "the copy refused a record of P for a gap and never closed it")
	})
	t.Run("a closed gap opens", func(t *testing.T) {
		node := promoted(t, func(rep *Replicator) {
			gap(t, rep)
			rep.cfg.CatchUpSource = func(uint16, uint64, PairPositions) (string, error) {
				return "", &noCatchUpSourceError{ownerReady: true}
			}
			if err := rep.CatchUpAsCopy(context.Background(), slot, u33DB); err != nil {
				t.Fatalf("the copy's catch-up: %v", err)
			}
			rep.dropCurrentMarks() // so that only the gap's own memory is under test
		})
		if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err != nil || target != own {
			t.Fatalf("target %s err %v, want %s: the catch-up closed the gap", target, err, own)
		}
	})
}

// owned reports how many pairs V owns in state, and the reply every other copy gives in these tests.
func (r restartedReturn) owned(state cluster.ClusterState) int {
	table, count := cluster.BuildTable(state), 0
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 2); ok && owner.ID == "V" {
			count++
		}
	}
	return count
}

// TestARestartAfterAReturnReadsEveryOwnedPair: the covered epoch that such a restart keeps down rises
// again without a client using each pair, once every owned pair was held and has read its other copies.
func TestARestartAfterAReturnReadsEveryOwnedPair(t *testing.T) {
	scene := newRestartedReturn(t)
	clean := coveredReading{FirstPassDone: true}
	held := cluster.Position{Epoch: 2, Seq: 9}

	t.Run("the holds open, read the other copies and the covered epoch rises", func(t *testing.T) {
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 1})
		for _, peer := range []string{"M", "X"} {
			node.link.replies[peer] = PositionReply{State: PositionStateReady}
		}
		node.link.replies["M"] = PositionReply{State: PositionStateReady, AppliedPos: held}
		owedFeed(node, scene.back)
		node.h.openUnreadReturnHolds()
		if got, want := node.h.HoldCounts(u33DB).Awaiting, scene.owned(scene.back); got != want {
			t.Fatalf("%d pairs are held after the restart, want the %d this node owns", got, want)
		}
		if raiseCovered(t, node.h, clean) {
			t.Fatal("the covered epoch rose while the pairs are held")
		}
		node.clock.set(10 * u33Bound)
		_ = node.h.Tick(context.Background()) // the pair's record is still below what M holds
		if target, known := node.h.CachedTarget(scene.slot, u33DB); !known || target != held {
			t.Fatalf("target %s (known %v), want M's %s", target, known, held)
		}
		for slot := range uint16(barrierSlots) {
			u33SetApplied(node.pairs, slot, u33DB, held)
		}
		for range 100 {
			if err := node.h.Tick(context.Background()); err != nil {
				t.Fatalf("Tick: %v", err)
			}
			if node.h.HoldCounts(u33DB).Awaiting == 0 {
				break
			}
		}
		if !raiseCovered(t, node.h, clean) || node.h.CoveredEpoch() != 3 {
			t.Fatalf("every owned pair has read its other copies and the covered epoch is %d, want 3 (%+v)", node.h.CoveredEpoch(), node.h.HoldCounts(u33DB))
		}
	})
	t.Run("an opened pair still answers an old owner that replays the move", func(t *testing.T) {
		// M restarted too and replays the move of epoch 3, so it holds the pair sending until V answers its
		// HANDOFF_REQ (BUG-1048). An entry left behind by the hold would swallow the request.
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 1})
		for _, peer := range []string{"M", "X"} {
			node.link.replies[peer] = PositionReply{State: PositionStateReady}
		}
		owedFeed(node, scene.back)
		node.h.openUnreadReturnHolds()
		node.clock.set(10 * u33Bound)
		for range 100 {
			_ = node.h.Tick(context.Background())
			if node.h.HoldCounts(u33DB).Awaiting == 0 {
				break
			}
		}
		_ = node.h.Tick(context.Background())
		if err := node.h.OnHandoffReq("M", u33Env(kindHandoffReq, 3, u33DB), HandoffReq{FromEpoch: 2, ToEpoch: 3, Bitmap: BitmapOfSlots([]uint16{scene.slot})}); err != nil {
			t.Fatalf("OnHandoffReq: %v", err)
		}
		if _, _, readies := node.link.counts(); readies == 0 {
			t.Fatal("V owns the pair, holds no barrier for it and answered no READY: M's sending hold never ends")
		}
		if flags := u33Flags(node.pairs, scene.slot); flags&(flagReplayed|flagStopProved) != flagReplayed|flagStopProved {
			t.Fatalf("the pair does not serve after its hold ended: flags %05b", flags)
		}
	})
	t.Run("the other copy goes down before it answered", func(t *testing.T) {
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 1})
		node.link.silent["M"] = true
		owedFeed(node, scene.back)
		node.h.openUnreadReturnHolds()
		owedFeed(node, scene.gone)
		raiseCovered(t, node.h, clean)
		wantHeldFor(t, node, scene.slot, 3, "M", "M went down before V read it")
	})
	t.Run("a pair whose boot replay is not finished keeps the covered epoch down", func(t *testing.T) {
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 1})
		owedFeed(node, scene.back)
		replaying := func(on bool) {
			node.pairs.With(scene.slot, u33DB, func(p *cluster.Pair) {
				p.Flags = 0
				if on {
					p.Flags = flagReplayNeeded | flagBootReplay
				}
			})
		}
		replaying(true)
		node.h.openUnreadReturnHolds()
		if got, want := node.h.HoldCounts(u33DB).Awaiting, scene.owned(scene.back)-1; got != want {
			t.Fatalf("%d pairs are held, want %d: all but the one that replays", got, want)
		}
		if !node.h.returnUnread {
			t.Fatal("the return counts as read while a pair's boot replay is not finished")
		}
		replaying(false)
		node.h.openUnreadReturnHolds()
		if u33Flags(node.pairs, scene.slot)&flagAwaiting == 0 || node.h.returnUnread {
			t.Fatalf("the replay finished: pair flags %05b, return unread %v, want it held and nothing left to open", u33Flags(node.pairs, scene.slot), node.h.returnUnread)
		}
	})
	t.Run("a pair that already serves is not held again", func(t *testing.T) {
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 1})
		owedFeed(node, scene.back)
		node.pairs.With(scene.slot, u33DB, func(p *cluster.Pair) { p.Flags = flagReplayed | flagStopProved })
		node.h.openUnreadReturnHolds()
		if flags := u33Flags(node.pairs, scene.slot); flags != flagReplayed|flagStopProved {
			t.Fatalf("a serving pair was held again: flags %05b", flags)
		}
	})
	t.Run("a restart without a return opens nothing", func(t *testing.T) {
		node, _ := scene.boot(HoldFacts{CoveredEpoch: 3})
		owedFeed(node, scene.back)
		node.h.openUnreadReturnHolds()
		if got := node.h.HoldCounts(u33DB).Held; got != 0 {
			t.Fatalf("%d pairs are held although the covered epoch covers this node's last return", got)
		}
	})
}

// TestACurrentCopysHoldReopenedByAnotherCommitStillOpens pins BUG-1279: the first rule said that a hold
// still waiting when a commit reopens it never vouches. Taken by the letter, an ordinary failover onto a
// current copy waits for the dead owner up to dead_ms whenever an unrelated commit (here a member that
// joins) lands inside the stop bound. The pair did not leave this node and nothing ordered it since the
// hold opened, so the record is worth what it was worth then.
func TestACurrentCopysHoldReopenedByAnotherCommitStillOpens(t *testing.T) {
	at := func(epoch int64, pState cluster.MemberState, pDown int64, joiner cluster.MemberState) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("P", pState, 1, 1, pDown),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
			owedRow("Y", joiner, 1, 1, 0),
		})
	}
	states := []cluster.ClusterState{
		at(1, cluster.MemberActive, 0, cluster.MemberJoining),
		at(2, cluster.MemberDown, 2, cluster.MemberJoining),
		at(3, cluster.MemberDown, 2, cluster.MemberActive),
	}
	slot := owedRankedSlot(t, []cluster.ClusterState{states[0], states[2]}, [][]string{{"P", "V"}, {"P", "V"}})
	own := cluster.Position{Epoch: 1, Seq: 4}
	node, _ := owedFactsNode("V", HoldFacts{})
	u33SetApplied(node.pairs, slot, u33DB, own)
	node.catch.current = map[pairKey]bool{{slot, u33DB}: true}
	for _, state := range states {
		owedFeed(node, owedSeed(t, state, slot, "P", "V"))
	}
	if target, err := node.h.Target(context.Background(), slot, u33DB, 2); err != nil || target != own {
		t.Fatalf("target %s err %v, want %s: the copy was current when its owner went down", target, err, own)
	}
}
