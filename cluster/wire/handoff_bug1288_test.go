package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestARestartedCopyDoesNotVouchForADatabaseItReplayed is BUG-1288. V restarts without being committed
// down, so its committed log replays from before the database was created: the first state its Handoff
// is fed does not list it. V has proved no pair since it started, and P may have ordered alone while V
// was not running. Promoted when P goes down, V must wait for P, as it does when the first state lists
// the database. A database created after the replay ended is one V missed nothing of.
func TestARestartedCopyDoesNotVouchForADatabaseItReplayed(t *testing.T) {
	at := func(epoch, seq int64, pState cluster.MemberState, pDown int64, databases ...int64) cluster.ClusterState {
		state := u33State(epoch, 2, []cluster.Member{
			owedRow("P", pState, 1, 1, pDown),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		}, databases...)
		if len(databases) == 0 {
			state.Databases = nil // u33State lists u33DB when it is given none
		}
		state.StateSeq, state.Settings.DeadMs = seq, 600000
		state.NextDatabaseID = int64(u33DB) + int64(len(databases))
		return state
	}
	const listed = int64(u33DB)
	empty := at(1, 1, cluster.MemberActive, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{empty}, [][]string{{"P", "V"}})
	created := owedSeed(t, at(1, 2, cluster.MemberActive, 0, listed), slot, "P", "V")
	gone := owedSeed(t, at(2, 3, cluster.MemberDown, 2, listed), slot, "P", "V")
	own := cluster.Position{Epoch: 1, Seq: 4}

	// replaying is V's new process, fed the states its log replays, before it knows the log has ended.
	replaying := func(replayed ...cluster.ClusterState) *u33Node {
		node, _ := owedFactsNode("V", HoldFacts{})
		cfg := node.h.cfg
		cfg.Restarted = true
		node.h = NewHandoff(cfg)
		u33SetApplied(node.pairs, slot, u33DB, own)
		owedFeed(node, replayed...)
		return node
	}
	// boot is replaying once the replay has ended; the last state fed is the loaded one.
	boot := func(replayed ...cluster.ClusterState) *u33Node {
		node := replaying(replayed...)
		node.h.MarkLoaded(replayed[len(replayed)-1].NextDatabaseID)
		return node
	}

	t.Run("the first state lists the database", func(t *testing.T) {
		node := boot(created)
		owedFeed(node, gone)
		wantHeldFor(t, node, slot, 1, "P", "V restarted and has proved no pair since")
	})
	t.Run("the replay creates the database", func(t *testing.T) {
		node := boot(empty, created)
		owedFeed(node, gone)
		wantHeldFor(t, node, slot, 1, "P", "V restarted and has proved no pair since; the database is older than its process")
	})
	// The supervisor asks whether the log is applied once a step, before it feeds the states of that
	// step: the replay can end, and P's down commit be fed, before MarkLoaded has run.
	t.Run("the take-over is decided before the replay is marked done", func(t *testing.T) {
		node := replaying(empty, created, gone)
		wantHeldFor(t, node, slot, 1, "P", "V does not know yet which databases are older than its process")
		node.h.MarkLoaded(gone.NextDatabaseID)
		wantHeldFor(t, node, slot, 1, "P", "the replay is marked done and V has still proved no pair")
	})
	t.Run("the database is created after the replay", func(t *testing.T) {
		node := boot(empty)
		owedFeed(node, created, gone)
		if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err != nil || target != own {
			t.Fatalf("target %s err %v, want %s: V ran since before the database existed", target, err, own)
		}
	})
}
