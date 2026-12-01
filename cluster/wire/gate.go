package wire

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// gateAskFanout bounds how many POSITION_QUERYs one pair has in flight at once.
const gateAskFanout = 32

// gateInterval is the gate's period without a wake. A pass also runs on every reconcile
// that touches a retired pair; the period covers a member that answered nothing then.
const gateInterval = 30 * time.Second

// gateGroupPairs is how many pairs the gate retires as one group. Each step of a group (the
// retiring records, the range deletes, the deleted records) is made durable by one store sync
// for the whole group, where each pair used to pay its own: three syncs per pair, about ten
// pairs a second on a disk whose sync costs 17 ms, minutes for the third of a node's pairs a
// join takes away (BUG-0901). The bound keeps a group's pairs from waiting on a long pass.
const gateGroupPairs = 64

// gateDeps is everything the gate driver needs from its node; tests fill it with fakes.
type gateDeps struct {
	Self      string
	Recon     *Reconciler
	Committed func() cluster.ClusterState
	// Epoch is the committed epoch. A pass reads it before its asks and again after
	// them, and drops the answers when it moved.
	Epoch func() uint64
	Ask   func(ctx context.Context, node string, q PositionQuery) (PositionReply, error)
	// Delete is the budgeted range delete without its sync (Puller.deleteRangeUnsynced); it
	// charges the reclaim budget. The gate syncs once after the deletes of a group.
	Delete func(ctx context.Context, key reconcileKey) error
	// Sync makes every write the store holds durable (KV.Sync): the one sync a step of a group
	// of pairs shares.
	Sync func() error
	// Queue starts the seed of a pair the gate deleted because it came back into the
	// target set (Puller.Queue).
	Queue func(slot uint16, db uint64)
	// Report carries the RETIRE notes and says when one committed.
	Report  *seedReporter
	OnError func(error)
	// Deferred says a pair's boot replay has not finished, so its log holds records the fence
	// does not cover; the gate passes nothing for it (BUG-0760).
	Deferred func(slot uint16, db uint64) bool
	// Diverged says this node's cluster state is known to disagree with the cluster's: the gate
	// then decides and deletes nothing, because the state it judges a pair against is frozen
	// (BUG-0781). Nil means the state is trusted.
	Diverged func() bool
}

// gateDriver decides when a retired copy's range may be deleted (seeding §8).
type gateDriver struct {
	deps gateDeps
	wake chan struct{} // one pending wake; Kick never blocks
	// awaiting holds the pairs whose range is deleted and whose RETIRE was noted; the
	// value is true once the reporter said it committed and only the record is left to
	// remove. Pass is the only user, so it needs no lock.
	awaiting map[reconcileKey]bool
	// placing ranks the committed state into the table the copy sets are read from
	// (reconcilePlacingTable). A test counts how often a pass ranks it.
	placing func(state cluster.ClusterState, self string) *cluster.SlotTable
}

// newGateDriver returns a driver that has run no pass yet.
func newGateDriver(deps gateDeps) *gateDriver {
	return &gateDriver{deps: deps, wake: make(chan struct{}, 1), awaiting: make(map[reconcileKey]bool), placing: reconcilePlacingTable}
}

// Kick asks the driver to run a pass soon. A wake already pending covers it.
func (g *gateDriver) Kick() {
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// Run runs a pass on every wake and every gateInterval tick until ctx is done. A pass
// error goes to OnError, except the one a cancelled context causes: that is the shutdown.
func (g *gateDriver) Run(ctx context.Context) {
	ticker := time.NewTicker(gateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.wake:
		case <-ticker.C:
		}
		if err := g.Pass(ctx); err != nil && ctx.Err() == nil {
			g.deps.OnError(err)
		}
	}
}

// Pass runs one pass over the retired and retiring pairs. It first removes the records
// whose RETIRE committed. Then, for a retired pair, it asks the copies for their position
// and feeds every answer to the pair's machine as evidence; a failed ask holds the gate
// and is reported once per member per pass; when the machine opens the gate the pair joins
// the group that is deleted next (retireGroup). A retiring pair joins it with no evidence. A
// pair whose database is not in the committed state is skipped, so no query goes out for it.
func (g *gateDriver) Pass(ctx context.Context) error {
	if g.deps.Diverged != nil && g.deps.Diverged() {
		// The gate opens a range delete from the committed state and the copies' answers; a
		// frozen state is not the cluster's, and with replication factor 1 the range is the only copy.
		return nil
	}
	g.removeCommitted()
	state := g.deps.Committed()
	reported := make(map[string]bool)
	// table is state ranked for this node, built for the first retired pair and shared by the
	// rest: the state is read once per pass, and ranking it sorts every slot (BUG-0980).
	var table *cluster.SlotTable
	var group []reconcileKey
	for _, key := range g.deps.Recon.PairsIn(machine.SeedRetired, machine.SeedRetiring) {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("seed gate pass: %w", err)
		}
		if _, ok := gateDBRF(state, key.db); !ok {
			continue
		}
		if _, waiting := g.awaiting[key]; waiting {
			continue // deleted, and the record stays until its RETIRE commits
		}
		if g.deps.Deferred != nil && g.deps.Deferred(key.slot, key.db) {
			continue // its log holds records the fence does not cover (BUG-0760)
		}
		rec, held := g.deps.Recon.Record(key.slot, key.db)
		if !held {
			continue
		}
		switch rec.State {
		case machine.SeedRetired:
			if table == nil {
				table = g.placing(state, g.deps.Self)
			}
			act, err := g.askPair(ctx, key, gateView{state: state, table: table}, reported)
			if err != nil {
				return err
			}
			if act.Do == machine.SlotDeleteRange || act.Do == machine.SlotDeleteRangeThenSeed {
				group = append(group, key)
			}
		case machine.SeedRetiring:
			group = append(group, key)
		}
		if len(group) >= gateGroupPairs {
			g.retireGroup(ctx, group)
			group = group[:0]
		}
	}
	g.retireGroup(ctx, group)
	return nil
}

// removeCommitted drops the record of every awaiting pair whose RETIRE committed, and syncs
// once for all of them. The reporter says so once, so the answer is kept until the record is
// gone. Nothing waits for the removal to be durable: a record that comes back after a power
// cut is retired with its bit clear, and the gate retires it again.
func (g *gateDriver) removeCommitted() {
	removed := false
	for key, committed := range g.awaiting {
		if !committed {
			committed = g.deps.Report.RetireDone(key.db, key.slot)
			g.awaiting[key] = committed
		}
		if !committed {
			continue
		}
		if _, err := g.deps.Recon.FeedUnsynced(key.slot, key.db, machine.RetireCommitted{}); err != nil {
			g.deps.OnError(fmt.Errorf("seed gate: remove the record of slot %d of database %d: %w", key.slot, key.db, err))
			continue
		}
		delete(g.awaiting, key)
		removed = true
	}
	if removed {
		g.sync("the removed records")
	}
}

// sync makes the group's last step durable and reports whether it did.
func (g *gateDriver) sync(what string) bool {
	if err := g.deps.Sync(); err != nil {
		g.deps.OnError(fmt.Errorf("seed gate: sync %s: %w", what, err))
		return false
	}
	return true
}

// retireGroup deletes the ranges of a group of pairs: the pairs whose gate the machine opened
// in this pass, and the pairs a crash or a failed step left retiring. It keeps, for every pair
// of the group, the order one pair had alone, and pays one store sync per step instead of one
// per pair and step:
//
//  1. RetireStarted commits each retiring record, with the fence the disk holds now, and the
//     machine decides whether the delete may run at all. One sync covers them. No key of any
//     pair of the group goes before that sync: when it fails nothing is deleted, the records
//     stay retiring, and the next pass starts here again, with the sync first.
//  2. The ranges are deleted, and one sync covers the deletes.
//  3. RetireDeleted tells each machine, one sync covers the records, and the RETIREs are noted.
//
// A power cut inside a group leaves each pair at a state it could be left at alone: retired
// with its range whole, retiring (the delete is finished from the disk), or retired again
// with its range gone.
func (g *gateDriver) retireGroup(ctx context.Context, group []reconcileKey) {
	deleting := make([]reconcileKey, 0, len(group))
	for _, key := range group {
		if g.startDelete(key) {
			deleting = append(deleting, key)
		}
	}
	if len(deleting) == 0 || !g.sync("the retiring records") {
		return
	}
	deleted := make([]reconcileKey, 0, len(deleting))
	for _, key := range deleting {
		if err := g.deps.Delete(ctx, key); err != nil {
			g.deps.OnError(fmt.Errorf("seed gate: delete slot %d of database %d: %w", key.slot, key.db, err))
			continue
		}
		deleted = append(deleted, key)
	}
	if len(deleted) == 0 || !g.sync("the range deletes") {
		return
	}
	finished := make([]finishedDelete, 0, len(deleted))
	for _, key := range deleted {
		act, err := g.deps.Recon.FeedUnsynced(key.slot, key.db, machine.RetireDeleted{})
		if err != nil {
			g.deps.OnError(fmt.Errorf("seed gate: finish the delete of slot %d of database %d: %w", key.slot, key.db, err))
			continue
		}
		finished = append(finished, finishedDelete{key, act})
	}
	// The records are fed, so the machines hold "deleted" whether or not this sync succeeds,
	// and a pair that was not noted now would wait for a reconcile to note it. A record that
	// is not durable is retiring on the disk, which finishes the same way after a power cut.
	g.sync("the deleted records")
	for _, done := range finished {
		g.noteDeleted(done.key, done.act)
	}
}

// finishedDelete is a pair whose range delete finished and what its machine answered.
type finishedDelete struct {
	key reconcileKey
	act machine.SlotAction
}

// startDelete reports whether the pair's range is to be deleted now. A retiring pair is: its
// delete started before. A retired pair is fed RetireStarted, which writes the retiring
// record, unsynced, with the fence the disk holds now; the machine decides whether the delete
// may run at all.
func (g *gateDriver) startDelete(key reconcileKey) bool {
	rec, held := g.deps.Recon.Record(key.slot, key.db)
	if !held {
		return false
	}
	if rec.State == machine.SeedRetiring {
		return true
	}
	snap := g.deps.Recon.cfg.Store.NewSnapshot()
	fence, _, err := reconcileReadFence(snap, key)
	snap.Discard()
	if err != nil {
		g.deps.OnError(fmt.Errorf("seed gate: slot %d of database %d: %w", key.slot, key.db, err))
		return false
	}
	started, err := g.deps.Recon.FeedUnsynced(key.slot, key.db, machine.RetireStarted{Fence: fence})
	if err != nil {
		g.deps.OnError(fmt.Errorf("seed gate: start the delete of slot %d of database %d: %w", key.slot, key.db, err))
		return false
	}
	return started.Do == machine.SlotDeleteRange
}

// noteDeleted acts on what the machine answered a finished delete. Out of the target set the
// RETIRE is noted and the record waits for it; back in the target set the machine has already
// started a fresh seed, which the puller is asked to run, and no RETIRE is noted: the bit is
// not cleared for a copy that is wanted again.
func (g *gateDriver) noteDeleted(key reconcileKey, act machine.SlotAction) {
	switch {
	case act.ProposeRetire:
		g.deps.Report.NoteDeleted(key.db, key.slot)
		g.awaiting[key] = false
	case act.Do == machine.SlotRestartSeed:
		g.deps.Queue(key.slot, key.db)
	}
}

// gateView is the committed state one pass judges its pairs against, and that state ranked
// for this node.
type gateView struct {
	state cluster.ClusterState
	table *cluster.SlotTable
}

// askPair asks the other copies of one retired pair and feeds the answers to its
// machine, in copy order, and returns the last action the machine gave. When the
// committed epoch moved during the asks, the answers name a view that is gone, so
// none is fed and the action is empty.
func (g *gateDriver) askPair(ctx context.Context, key reconcileKey, view gateView, reported map[string]bool) (machine.SlotAction, error) {
	var act machine.SlotAction
	epoch := g.deps.Epoch()
	members := gateCopies(view.table, view.state, g.deps.Self, key.slot, key.db)
	answers := g.askAll(ctx, key, members)
	if err := ctx.Err(); err != nil {
		return act, fmt.Errorf("seed gate pass: %w", err)
	}
	for i, id := range members {
		if answers[i].err != nil && !reported[id] {
			reported[id] = true
			g.deps.OnError(fmt.Errorf("seed gate: %w", answers[i].err))
		}
	}
	if g.deps.Epoch() != epoch {
		return act, nil
	}
	for i, id := range members {
		if answers[i].err != nil {
			continue
		}
		ev := machine.PositionReplied{
			Node:    id,
			Epoch:   epoch,
			State:   machine.SlotState(answers[i].reply.State),
			Applied: answers[i].reply.AppliedPos,
		}
		var err error
		if act, err = g.deps.Recon.Feed(key.slot, key.db, ev); err != nil {
			return act, fmt.Errorf("seed gate: feed the position of %s: %w", id, err)
		}
	}
	return act, nil
}

// gateAnswer is one member's answer to a POSITION_QUERY.
type gateAnswer struct {
	reply PositionReply
	err   error
}

// askAll asks every member at once, at most gateAskFanout in flight, and returns
// once all have answered. The goroutines are joined before it returns, so a pass
// leaves none behind.
func (g *gateDriver) askAll(ctx context.Context, key reconcileKey, members []string) []gateAnswer {
	answers := make([]gateAnswer, len(members))
	inFlight := make(chan struct{}, gateAskFanout)
	var wg sync.WaitGroup
	for i, id := range members {
		inFlight <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-inFlight }()
			answers[i].reply, answers[i].err = g.deps.Ask(ctx, id, PositionQuery{Slot: key.slot, DB: key.db})
		}()
	}
	wg.Wait()
	return answers
}

// PairsIn lists the held pairs whose disk record is in one of states, sorted by
// database and then slot. It is what a pass walks, so the order it returns is
// the order the pass acts in.
func (r *Reconciler) PairsIn(states ...uint8) []reconcileKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	var keys []reconcileKey
	for key, p := range r.pairs {
		if p.present && slices.Contains(states, p.disk.State) {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b reconcileKey) int {
		if a.db != b.db {
			return cmpUint(a.db, b.db)
		}
		return cmpUint(uint64(a.slot), uint64(b.slot))
	})
	return keys
}

// gateCopies is the committed copy set of a pair without self: what the gate asks. table is
// state ranked for self (reconcilePlacingTable). A database that is not in state has no copies.
func gateCopies(table *cluster.SlotTable, state cluster.ClusterState, self string, slot uint16, db uint64) []string {
	rf, ok := gateDBRF(state, db)
	if !ok {
		return nil
	}
	copies := table.Copies(slot, rf)
	ids := make([]string, 0, len(copies))
	for _, m := range copies {
		if m.ID != self {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// gateDBRF returns the replication factor of the database with id db, and false
// when the committed state does not hold that database.
func gateDBRF(state cluster.ClusterState, db uint64) (int, bool) {
	for _, database := range state.Databases {
		if uint64(database.ID) == db {
			return int(database.RF), true
		}
	}
	return 0, false
}

// gainerGap names the first pair of a leaving member whose next copy set has a member that has not reported it ready.
type gainerGap struct {
	Database string
	Slot     uint16
	Member   string
}

// gainersReady is true when, for every pair the leaving member holds, every member of the pair's copy set without the leaver holds the committed SEEDED bit.
// The leaver's own bit does not count: once it is gone the pair has no copy of it. It reads only the committed rows: never a record, never a round trip.
func gainersReady(state cluster.ClusterState, leaving string) (gainerGap, bool) {
	next := state
	next.Members = slices.DeleteFunc(slices.Clone(state.Members), func(m cluster.Member) bool { return m.ID == leaving })
	now, after := cluster.BuildTable(state), cluster.BuildTable(next)
	rows := newSeedBitRows(state)
	for _, database := range state.Databases {
		for slot := range uint16(storage.SlotCount) {
			if !slices.ContainsFunc(now.Copies(slot, int(database.RF)), func(m cluster.Member) bool { return m.ID == leaving }) {
				continue
			}
			for _, member := range after.Copies(slot, int(database.RF)) {
				if !rows.Holds(member.ID, database.ID, slot) {
					return gainerGap{Database: database.Name, Slot: slot, Member: member.ID}, false
				}
			}
		}
	}
	return gainerGap{}, true
}
