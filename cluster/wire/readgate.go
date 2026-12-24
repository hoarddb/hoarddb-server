package wire

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// SlotStates reports the persisted state of a (slot, database) pair record.
type SlotStates interface {
	// State is the pair's record state; machine.SlotAbsent when this node holds none.
	State(slot uint16, db uint64) machine.SlotState
	// Serves says a copy on this node may answer a read: the record is ready, is not asked to
	// rebuild (LOG_BELOW_HORIZON), has been reconciled in this process and is in the target
	// set. The on-disk State alone says none of the last three.
	Serves(slot uint16, db uint64) bool
}

// ReadGateConfig is the collaborators of a ReadGate.
type ReadGateConfig struct {
	// Topology is the committed cluster state.
	Topology Topology
	// Pairs is the owner's pair state, the same set the Writer holds.
	Pairs *cluster.PairSet
	// Clock is the boot clock the lease re-check reads.
	Clock machine.Clock
	// Wall is the wall reading the serve-time lease cross-check compares with Clock (BUG-1178).
	// Nil sends no reading, which skips the cross-check.
	Wall func() time.Duration
	// Lease is the node's lease.
	Lease ServeChecker
	// Schema is the declaration cache.
	Schema Schema
	// Slots is the pair records' state, so a pair that is seeding or retired serves nothing.
	Slots SlotStates
	// Settled reports whether the Handoff has been fed the given committed epoch (BUG-0758).
	// A rank-1 pair is held while it is false, whatever flags it carries. Nil is always settled.
	Settled func(committed uint64) bool
	// Undecided says, after a restart and before the node knows which pairs it owns, what it is
	// waiting for ("" when decided or never restarted). Nil is always decided.
	Undecided func() string
	// Demand is told which rank-1 pair a read found held, so the Handoff advances it first
	// (BUG-0973). Nil is no-op.
	Demand func(slot uint16, db uint64)
}

// ReadGate is the admission of a read: 2, 3, 3a and 4 through machine.Check, the
// one re-admission of check 4, the pair-record state, and the lease re-check. It
// takes no position and no pair lock, so a read never delays a write. The keyed
// Reader and the SLOT_LIST/SLOT_COUNT scanner share it, so the two read paths
// cannot disagree about when a pair may be read.
type ReadGate struct{ cfg ReadGateConfig }

// NewReadGate returns a gate over cfg.
func NewReadGate(cfg ReadGateConfig) *ReadGate { return &ReadGate{cfg: cfg} }

// ReadRequest is one keyed read reaching a node.
type ReadRequest struct {
	// Slot is the slot of the document's placement key.
	Slot uint16
	// DBID and BucketID name the bucket.
	DBID, BucketID uint64
	// EncID is the document's encoded _id_.
	EncID []byte
	// ID is the id as the caller spelled it, for the refusal texts; empty prints the encoding.
	ID string
	// RequestID is the client's request id, kept when the read is held or forwarded.
	RequestID [16]byte
	// ClientEpoch is the epoch a client prologue carried, 0 for "route it for me".
	ClientEpoch uint64
	// FromNode marks a node frame, whose FrameEpoch check 1 compares instead.
	FromNode bool
	// FrameEpoch is the epoch a node frame carried.
	FrameEpoch uint64
	// Hop is the forward count of check 3: 1 means the read was already rerouted once.
	Hop uint8
	// Local lets a copy answer: the caller accepts the replication lag of this node's copy
	// (the per-call form of cluster.stale_reads).
	Local bool
	// Fields projects the body: nil returns every declared field; a non-nil slice (empty
	// allowed) is the scalar field ids to return besides _id_, ascending, and no store
	// field is read.
	Fields []uint16
	// Snapshot is the dump session the read goes through, all zeros for none (online dump 4.4).
	Snapshot [16]byte
	// User is the session user of a pinned read at its entry, checked against the pin's; a
	// member's frame (FromNode) carries none, the entry having checked it.
	User string
}

// Pinned reports whether the read goes through a dump snapshot.
func (r ReadRequest) Pinned() bool { return r.Snapshot != [16]byte{} }

// ReadVerdict is what the gate decided for a read it did not refuse.
type ReadVerdict struct {
	// Held says the pair is in a hold: nothing may be answered, and the caller parks the read.
	Held bool
	// HoldCause says why, for the refusal when nothing is left to wait for.
	HoldCause string
	// Forward says this node is not the owner: the caller reroutes the read once, to Owner.
	Forward bool
	// Owner is the node that owns the slot at the committed epoch, empty when none does.
	Owner string
	// Decl is the declaration the read was admitted with.
	Decl machine.Declaration
	// Table is its effective field table at the published version.
	Table machine.FieldTable
	// Expire is its effective expiry declaration at the published version.
	Expire machine.ExpireTable
	// Version is the effective declaration version.
	Version int64
}

// Answerable reports a verdict that lets this node answer from its own store.
func (v ReadVerdict) Answerable() bool { return !v.Held && !v.Forward }

// MissCause says why this node cannot vouch that a document it does not hold is absent: the pair is
// in a hold (a restart that has not replayed, a handoff that has not proved the previous owner
// stopped, a catch-up, a seed). It is "" when a miss from this node is final. A document the node
// does hold is never in question, so only the miss path asks (BUG-0981).
func (g *ReadGate) MissCause(slot uint16, db uint64) string {
	dbRow, ok := g.cfg.Topology.Database(db)
	if !ok {
		return ""
	}
	owner, held := g.owner(slot, dbRow.RF)
	rank1 := held && owner.ID == g.cfg.Topology.Self()
	settled := g.cfg.Settled == nil || g.cfg.Settled(g.cfg.Topology.Committed())
	pair := g.cfg.Pairs.ReadView(slot, db)
	req := ReadRequest{Slot: slot, DBID: db}
	cause := g.holdCause(pair, rank1, settled, req)
	if cause != "" && rank1 && g.cfg.Demand != nil {
		g.cfg.Demand(slot, db)
	}
	return cause
}

// notReplayedCause is the hold cause of a rank-1 pair whose log tail is not marked replayed.
const notReplayedCause = "its log tail has not been replayed since the restart"

// MissCauseInSection is MissCause for a caller that holds a pair's lock: it reads the pair's
// published view and the slot's record and never asks the Handoff, whose lock is held while pair
// locks are taken (BUG-1332). So it neither names the restart's undecided window, which is read
// under that lock, nor raises the pair's demand; the caller makes the touch that does both once it
// is outside the lock (Node.missRefusalInSection).
func (g *ReadGate) MissCauseInSection(slot uint16, db uint64) string {
	dbRow, ok := g.cfg.Topology.Database(db)
	if !ok {
		return ""
	}
	owner, held := g.owner(slot, dbRow.RF)
	rank1 := held && owner.ID == g.cfg.Topology.Self()
	settled := g.cfg.Settled == nil || g.cfg.Settled(g.cfg.Topology.Committed())
	pair := g.cfg.Pairs.ReadView(slot, db)
	// The one case of holdCause that asks the Handoff: every case before it is ruled out here.
	if rank1 && settled && pair.Flags&(flagAwaiting|flagSending|flagBootReplay|flagReplayNeeded|flagReplayed) == 0 {
		return notReplayedCause
	}
	return g.holdCause(pair, rank1, settled, ReadRequest{Slot: slot, DBID: db})
}

// leaseDecision is one serve check; a refusal that names the lapse is given this decision.
func (g *ReadGate) leaseDecision() machine.LeaseDecision {
	return g.cfg.Lease.Serve(serveCheckNow(g.cfg.Clock, g.cfg.Wall, g.cfg.Topology.Committed()))
}

func (g *ReadGate) owner(slot uint16, rf int) (cluster.Member, bool) {
	return g.cfg.Topology.Table().Owner(slot, rf)
}

// readBudget counts the re-admissions allowed a read (machine.MaxReAdmissions), spent by
// whichever admission or confirmation needs them. It lives as long as the read does.
type readBudget struct{ readmits int }

// evaluation is one run of machine.Check with what the verdict needs of its inputs.
type evaluation struct {
	decision machine.AdmissionResult
	view     SchemaView
	table    machine.FieldTable
	owner    string
	cause    string
	// lease is the serve check the admission was judged on.
	lease machine.LeaseDecision
}

// holdCause says why a pair this node would read is held, in words a developer can act
// on. It is empty when no hold applies.
//
// A dump snapshot's open check relies on every input here either being fixed for the epoch or
// clearing only in a publish the PairSet's release count sees (the input table). A new hold
// reason added here must be added to that table, and must either bump the count (pairHoldMask,
// pairCleanMask) or be shown never to clear inside an epoch.
func (g *ReadGate) holdCause(pair cluster.Pair, rank1, settled bool, req ReadRequest) string {
	switch {
	case pair.Flags&flagAwaiting != 0:
		return awaitingCause(pair)
	case pair.Flags&flagSending != 0:
		return handoffHoldCause
	case !rank1:
		return ""
	case !settled:
		// The committed epoch may have just made this node the owner and the Handoff has not
		// opened its barrier yet; flags set earlier, as a copy, prove nothing (BUG-0758).
		return "this node has not yet applied the latest membership change"
	case pair.Flags&flagBootReplay != 0:
		return bootReplayHoldCause
	case pair.Flags&flagReplayNeeded != 0:
		return "its log has to be replayed after a failed apply"
	case pair.Flags&flagReplayed == 0:
		if cause := g.undecidedCause(); cause != "" {
			return cause
		}
		noteNotReplayed(req.Slot, req.DBID, pair)
		return notReplayedCause
	case pair.Flags&flagStopProved == 0:
		return "the previous owner has not yet been proved stopped"
	case pair.AppliedPos.Less(g.cfg.Topology.Target(req.Slot, req.DBID)):
		return "this node is catching up to the highest position the old copies report"
	}
	// A pair this node holds no record of (SlotAbsent) serves: it has only ever been
	// written here by its own owner path, and the flags above, not the record, say
	// whether it is current.
	switch g.cfg.Slots.State(req.Slot, req.DBID) {
	case machine.SlotSeeding:
		return "this node's copy is still seeding"
	case machine.SlotRetired:
		return "this node's copy is retired"
	case machine.SlotRetiring:
		return "this node's copy is retiring"
	}
	return ""
}

// undecidedCause is the restart's undecided window while the node is in it, "" otherwise.
func (g *ReadGate) undecidedCause() string {
	if g.cfg.Undecided == nil {
		return ""
	}
	return g.cfg.Undecided()
}

// evaluate fills machine.Admission for one read and runs machine.Check on it. The
// declaration is read first and ownership, the pair, the hold and the lease last, so
// the decision reflects the newest state the node has at the moment it is made.
func (g *ReadGate) evaluate(req ReadRequest, dbRow DatabaseInfo, readmits int) evaluation {
	return g.evaluateAs(req, dbRow, readmits, false)
}

// evaluateAs is evaluate for an owner (asCopy false) or for a ready copy answering as one.
func (g *ReadGate) evaluateAs(req ReadRequest, dbRow DatabaseInfo, readmits int, asCopy bool) evaluation {
	view := g.cfg.Schema.View(req.DBID, req.BucketID)
	table, version := machine.EffectiveTable(view.Decl, view.Published)
	owner, held := g.owner(req.Slot, dbRow.RF)
	rank1 := held && owner.ID == g.cfg.Topology.Self()
	if asCopy {
		// A copy answers as if it held the slot: CopyVerdict has already shown this node is in
		// the copy set and its pair record is ready, and the hold flags below are read as a
		// copy's (rank1 false), so a seeding or sending pair still refuses.
		rank1 = true
	}
	// Order matters (BUG-0758). Committed is read after the table, so an epoch in between
	// only holds longer. Settled is read before the pair: OnEpoch stores the applied epoch
	// only after it fed every pair, so a true answer means every feed that epoch makes was
	// published before the snapshot below, which therefore holds its barrier flags. Reading
	// the pair first would let a feed land between the two and admit a stale pair.
	settled := g.cfg.Settled == nil || g.cfg.Settled(g.cfg.Topology.Committed())
	pair := g.cfg.Pairs.ReadView(req.Slot, req.DBID)
	cause := g.holdCause(pair, rank1 && !asCopy, settled, req)
	if cause != "" && rank1 && !asCopy && g.cfg.Demand != nil {
		g.cfg.Demand(req.Slot, req.DBID)
	}
	if cause == "" && asCopy && pair.Flags&(flagReplayNeeded|flagBootReplay) != 0 {
		// A copy whose apply failed, or that has not replayed its log since a restart, is
		// behind by an unbounded amount: "no read, no ordered write, no copy apply".
		cause = "its log has to be replayed before this copy answers"
	}
	lease := g.leaseDecision()
	admission := machine.Admission{
		FromNode:        req.FromNode,
		FrameEpoch:      req.FrameEpoch,
		Committed:       g.cfg.Topology.Committed(),
		ClientEpoch:     req.ClientEpoch,
		Hold:            cause != "",
		Rank1:           rank1,
		LeaseValid:      lease.Valid,
		Lease:           lease,
		QuorumLost:      g.quorumLost(),
		Members:         g.cfg.Topology.Members(),
		Present:         view.Present,
		Missing:         view.Missing,
		Decl:            view.Decl,
		Seen:            view.Seen,
		Published:       view.Published,
		ReAdmitted:      readmits >= machine.MaxReAdmissions,
		PayloadBucketID: req.BucketID,
		AdmittedVersion: version,
		Hop:             req.Hop,
	}
	decision := machine.Check(admission)
	if decision.MarkBehind {
		markBehind(g.cfg.Lease, seenEpoch(req.FromNode, req.FrameEpoch, req.ClientEpoch), !req.FromNode)
	}
	return evaluation{decision: decision, view: view, table: table, owner: owner.ID, cause: cause, lease: lease}
}

// Admit is checks 1 to 4 for a read, with the transparent re-admissions of check 4: after a
// bump that left this bucket alone the declaration is refetched and the read goes on, up to
// machine.MaxReAdmissions times, and the miss after the last one is the refusal. A refusal is a *cluster.Error; a read the node may not
// answer yet is a verdict, not an error.
func (g *ReadGate) Admit(ctx context.Context, req ReadRequest) (ReadVerdict, error) {
	return g.admit(ctx, req, &readBudget{})
}

// admit is Admit drawing on a budget the caller keeps for the whole read.
func (g *ReadGate) admit(ctx context.Context, req ReadRequest, budget *readBudget) (ReadVerdict, error) {
	dbRow, ok := g.cfg.Topology.Database(req.DBID)
	if !ok {
		return ReadVerdict{}, g.refusal(cluster.CodeNotFound, req)
	}
	run := g.evaluate(req, dbRow, budget.readmits)
	// The fence stops asking once the budget reaches the bound, so this loop ends.
	for run.decision.ReAdmit {
		if err := g.cfg.Schema.Refetch(ctx, req.DBID, req.BucketID); err != nil {
			if refusal, silent := silentHolderRefusal(err); silent {
				return ReadVerdict{}, refusal
			}
			return ReadVerdict{}, g.refusal(refetchCode(err), req)
		}
		budget.readmits++
		run = g.evaluate(req, dbRow, budget.readmits)
	}
	return g.verdict(req, run)
}

// CopyVerdict decides whether this node may answer req from its own copy: it is in the
// slot's copy set but is not the owner, the machine's own serve rule holds for its pair (ready,
// not asked to rebuild, reconciled in this process, in the target set: SlotStates.Serves), the
// pair's hold flags are clear as a copy's, it has no failed apply or boot replay to finish, and the
// lease and declaration checks of Admit pass. It returns
// the verdict Admit would have given an owner, and ok true; ok false means the read must go
// to the owner. It never answers a pair that is seeding, retired, retiring, held or on a
// declaration it has to refetch, and it takes no pair lock and no position. A forwarded read
// (req.FromNode) is never answered by a copy: the sender asked the owner by name.
func (g *ReadGate) CopyVerdict(req ReadRequest) (ReadVerdict, bool) {
	if req.FromNode {
		return ReadVerdict{}, false
	}
	dbRow, ok := g.cfg.Topology.Database(req.DBID)
	if !ok || !g.holdsCopy(req.Slot, dbRow.RF) {
		return ReadVerdict{}, false
	}
	if !g.cfg.Slots.Serves(req.Slot, req.DBID) {
		return ReadVerdict{}, false
	}
	run := g.evaluateAs(req, dbRow, 0, true)
	if run.decision.ReAdmit {
		return ReadVerdict{}, false
	}
	verdict, err := g.verdict(req, run)
	if err != nil || !verdict.Answerable() {
		return ReadVerdict{}, false
	}
	return verdict, true
}

// holdsCopy reports that this node is in the copy set of slot and is not its owner.
func (g *ReadGate) holdsCopy(slot uint16, rf int) bool {
	self := g.cfg.Topology.Self()
	if owner, held := g.owner(slot, rf); held && owner.ID == self {
		return false
	}
	for _, member := range g.cfg.Topology.Table().Copies(slot, rf) {
		if member.ID == self {
			return true
		}
	}
	return false
}

func (g *ReadGate) verdict(req ReadRequest, run evaluation) (ReadVerdict, error) {
	switch {
	case run.decision.Code == cluster.CodeSchemaNotCurrent && run.decision.DatabaseMoved:
		return ReadVerdict{}, schemaKeptMovingRefusal(g.cfg.Schema, g.cfg.Topology, req.DBID, req.BucketID)
	case run.decision.Code != 0:
		return ReadVerdict{}, g.refusalFor(run.decision.Code, req, run.lease)
	case run.decision.Hold:
		return ReadVerdict{Held: true, HoldCause: run.cause}, nil
	case run.decision.Forward && run.owner == "":
		// Every copy is down: there is nobody to forward to, and refusal names the slot (BUG-1166).
		return ReadVerdict{}, g.refusal(cluster.CodeNotOwner, req)
	case run.decision.Forward:
		return ReadVerdict{Forward: true, Owner: run.owner}, nil
	}
	return ReadVerdict{Decl: run.view.Decl, Table: run.table, Expire: machine.EffectiveExpire(run.view.Decl, run.view.Published), Version: run.decision.EffectiveVersion}, nil
}

// holdRefusal is the answer for a read whose pair is still held after the Holder had
// nothing more to wait for: retryable, naming the cause, and not NOT_OWNER, because
// this node is the owner and no barrier is left to end.
func (g *ReadGate) holdRefusal(req ReadRequest, cause string) error {
	if cause == restartHoldCause {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"slot %d of %s cannot be read on this node yet: %s. Nothing was returned. Retry once every copy of the pair has answered",
			req.Slot, g.where(req), cause)}
	}
	if cause == handoffHoldCause {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"slot %d of %s cannot be read on this node yet: %s. Nothing was returned. The handoff ends once the previous owner answers, or once it is committed down after the cluster's failover_ms; 'nodes' shows whether it is up. Retry then",
			req.Slot, g.where(req), cause)}
	}
	if strings.HasPrefix(cause, restartUndecidedPrefix) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"slot %d of %s cannot be read on this node yet: %s. Nothing was returned. Retry in a few seconds; if it persists, 'nodes' shows whether this node is up and has joined the cluster",
			req.Slot, g.where(req), cause)}
	}
	if cause == bootReplayHoldCause {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"slot %d of %s cannot be read on this node yet: %s. Nothing was returned. Retry in a few seconds; 'nodes' shows whether the other nodes are up, which the replay needs",
			req.Slot, g.where(req), cause)}
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"slot %d of %s cannot be read on this node yet: %s. Nothing was returned. Retry in a few seconds; 'nodes' shows whether the previous owner is up and 'status seeding' shows this node's pulls",
		req.Slot, g.where(req), cause)}
}

// AdmitMask admits a scan of every slot in mask as a read of each: the owner of the
// slot, no hold, the pair readable, the bucket not dropping, a valid lease. A scan
// never reroutes and never waits. A slot another node owns is NOT_OWNER, the code the
// coordinator already follows to the current owner; a slot this node owns but holds is
// a retryable UNAVAILABLE with the cause, because the owner is this node and sending
// the caller to it again would loop (BUG-0764).
//
// The verdict is the per-slot loop's: the same code, text and first refusing slot. Slots
// this node owns and holds nothing on are admitted together (cleanRunEnd); every other slot,
// the first masked slot after each run included, goes through Admit itself, so a refusal is
// built by the one path that builds it.
func (g *ReadGate) AdmitMask(ctx context.Context, db, bucketID uint64, mask *cluster.SlotMask) error {
	slot, found := nextMasked(mask, 0)
	for found {
		if err := g.admitScanSlot(ctx, db, bucketID, slot); err != nil {
			return err
		}
		run := g.cleanRunEnd(db, mask, slot)
		if run.lastClean > slot {
			if err := g.confirmRun(ctx, db, bucketID, mask, slot, run); err != nil {
				return err
			}
		}
		slot, found = nextMasked(mask, run.next)
	}
	return nil
}

// admitScanSlot is Admit of one scanned slot as the scan reads it: a refusal, or a hold the
// scan cannot wait for, is the error.
func (g *ReadGate) admitScanSlot(ctx context.Context, db, bucketID uint64, slot uint16) error {
	req := ReadRequest{Slot: slot, DBID: db, BucketID: bucketID, ID: "(any document of the slot)", Hop: 1}
	verdict, err := g.Admit(ctx, req)
	if err != nil {
		return err
	}
	// Hop 1 makes a slot this node does not own a NOT_OWNER error in machine.Check, so a
	// verdict is never a Forward.
	if verdict.Held {
		return g.holdRefusal(req, verdict.HoldCause)
	}
	return nil
}

// nextMasked is the first slot at or after from that mask holds.
func nextMasked(mask *cluster.SlotMask, from uint16) (uint16, bool) {
	for slot := from; slot < storage.SlotCount; slot++ {
		if mask.Has(slot) {
			return slot, true
		}
	}
	return 0, false
}

// cleanRun is the stretch of a scan cleanRunEnd cleared without Admit.
type cleanRun struct {
	// lastClean is the last slot cleared; it is the first slot itself when none was.
	lastClean uint16
	// next is where the scan goes on: the first slot not cleared, storage.SlotCount when none.
	next uint16
	// committed and table are the epoch and slot table the run was judged on.
	committed uint64
	table     *cluster.SlotTable
}

// cleanRunEnd clears the masked slots after first that need no Admit of their own: this node
// owns the slot at the committed table and its pair is one the gate admits. Per slot it
// reads what Admit reads, in Admit's order: the owner row, the pair's published view
// (ReadView, which takes the map's read lock and the pair's view lock for one copy), the
// target position and the pair record's state. It takes no lock of its own, holds none from one
// slot to the next and waits on nothing, so it adds no lock order. It stops at the first slot
// it cannot clear, which then goes through Admit. The checks every slot shares (declaration,
// lease, quorum, epoch) are not read here; confirmRun re-reads them through Admit.
func (g *ReadGate) cleanRunEnd(db uint64, mask *cluster.SlotMask, first uint16) cleanRun {
	table := g.cfg.Topology.Table()
	committed := g.cfg.Topology.Committed()
	run := cleanRun{lastClean: first, next: storage.SlotCount, committed: committed, table: table}
	dbRow, known := g.cfg.Topology.Database(db)
	if !known || (g.cfg.Settled != nil && !g.cfg.Settled(committed)) {
		// Every owned pair is held until the epoch is settled; Admit says so for the next slot.
		run.next = first + 1
		return run
	}
	self := g.cfg.Topology.Self()
	for slot := first + 1; slot < storage.SlotCount; slot++ {
		if !mask.Has(slot) {
			continue
		}
		if !g.slotIsClean(table, dbRow.RF, self, db, slot) {
			run.next = slot
			return run
		}
		run.lastClean = slot
	}
	return run
}

// slotIsClean reports that this node owns slot and holdCause finds nothing to hold it
// on. A pair whose flags would make holdCause note a missing replay or ask the Handoff
// for the slot is not clean here: those side effects belong to the one slot that refuses,
// which goes through Admit.
func (g *ReadGate) slotIsClean(table *cluster.SlotTable, rf int, self string, db uint64, slot uint16) bool {
	ownerID, owned := table.OwnerID(slot, rf)
	if !owned || ownerID != self {
		return false
	}
	pair := g.cfg.Pairs.ReadView(slot, db)
	// The same masks the release count is judged with, so a new hold flag joins both.
	if pair.Flags&pairHoldMask != 0 || pair.Flags&pairCleanMask != pairCleanMask {
		return false
	}
	return g.holdCause(pair, true, true, ReadRequest{Slot: slot, DBID: db}) == ""
}

// confirmRun is the check that no slot of the run was cleared on a moment the slot-independent
// checks refused. Admit on the run's last slot, after every pair was read, shows the declaration,
// lease, quorum and epoch checks admit, as Admit did for the run's first slot before them, and
// the committed epoch and table are still the ones the run was judged on. When any of that
// fails, the run is admitted slot by slot, which is what the loop did.
func (g *ReadGate) confirmRun(ctx context.Context, db, bucketID uint64, mask *cluster.SlotMask, first uint16, run cleanRun) error {
	if g.cfg.Topology.Committed() == run.committed && g.cfg.Topology.Table() == run.table &&
		g.admitScanSlot(ctx, db, bucketID, run.lastClean) == nil &&
		g.cfg.Topology.Committed() == run.committed {
		return nil
	}
	slot, found := nextMasked(mask, first+1)
	for found && slot <= run.lastClean {
		if err := g.admitScanSlot(ctx, db, bucketID, slot); err != nil {
			return err
		}
		slot, found = nextMasked(mask, slot+1)
	}
	return nil
}

// idText is the id as the refusal texts spell it.
func (r ReadRequest) idText() string {
	if r.ID != "" {
		return r.ID
	}
	return "0x" + hex.EncodeToString(r.EncID)
}

func (g *ReadGate) refusalArgs(req ReadRequest) map[string]string {
	args := g.idArgs(req)
	g.nameArgs(req, args)
	return args
}

// idArgs is the refusal arguments the gate holds as ids, with the owner when there is one.
func (g *ReadGate) idArgs(req ReadRequest) map[string]string {
	committed := strconv.FormatUint(g.cfg.Topology.Committed(), 10)
	args := map[string]string{
		"node": g.cfg.Topology.Self(), "slot": strconv.FormatUint(uint64(req.Slot), 10),
		"db": strconv.FormatUint(req.DBID, 10), "bucket": strconv.FormatUint(req.BucketID, 10),
		"e": committed, "epoch": committed, "id": req.idText(),
		"e_seen": strconv.FormatUint(req.ClientEpoch, 10),
	}
	if dbRow, ok := g.cfg.Topology.Database(req.DBID); ok {
		if owner, held := g.owner(req.Slot, dbRow.RF); held {
			args["owner"] = owner.ID
		}
	}
	return args
}

// nameArgs replaces the database and bucket ids in args with their names (BUG-0759): the gate
// holds ids, a developer reads names. An id stays where the row or the declaration cache no
// longer has the name, as the owner-fence text does.
func (g *ReadGate) nameArgs(req ReadRequest, args map[string]string) {
	if dbRow, ok := g.cfg.Topology.Database(req.DBID); ok && dbRow.Name != "" {
		args["db"] = dbRow.Name
	}
	if name := g.cfg.Schema.View(req.DBID, req.BucketID).Name; name != "" {
		args["bucket"] = name
	}
}

// where is the bucket a read refusal speaks of: "app.users" when the gate knows both names,
// otherwise the ids it holds.
func (g *ReadGate) where(req ReadRequest) string {
	args := g.refusalArgs(req)
	if args["db"] == strconv.FormatUint(req.DBID, 10) || args["bucket"] == strconv.FormatUint(req.BucketID, 10) {
		return "database " + strconv.FormatUint(req.DBID, 10)
	}
	return args["db"] + "." + args["bucket"]
}

// refusal is the coded error of a read that was not answered. A placeholder this path
// cannot fill stays visible in the text rather than hiding.
func (g *ReadGate) refusal(code cluster.Code, req ReadRequest) error {
	return g.refusalFor(code, req, machine.LeaseDecision{})
}

// refusalFor is refusal for a read refused on lease: LEASE_LAPSED prints the figures of the lease
// decision the read was refused on, never those of a second serve check, which could race a renewal.
func (g *ReadGate) refusalFor(code cluster.Code, req ReadRequest, lease machine.LeaseDecision) error {
	code, seen := behindRefusal(g.cfg.Lease, code, g.cfg.Topology.Committed(), req.FromNode)
	// The schema fence names the bucket from its own read of the declaration, so it takes ids.
	args := g.idArgs(req)
	if code != cluster.CodeSchemaNotCurrent {
		g.nameArgs(req, args)
	}
	if _, named := args["owner"]; code == cluster.CodeNotOwner && !named {
		if dbRow, known := g.cfg.Topology.Database(req.DBID); known && isDownCopy(g.cfg.Topology.Table(), dbRow.RF, req.Slot, g.cfg.Topology.Self()) {
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: downCopyText(
				fmt.Sprintf("slot %d of %s", req.Slot, g.where(req)), g.cfg.Topology.Self(), "Nothing was returned.")}
		}
		// Nobody owns the slot, so there is no node to send the caller to.
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"every copy of slot %d of %s is down, so no node owns it. Nothing was returned. Run 'nodes' to see which members are down", req.Slot, g.where(req))}
	}
	if seen != 0 {
		args["e_seen"], args["kind"] = strconv.FormatUint(seen, 10), "request"
	}
	if code == cluster.CodeEpochFenced && seen == 0 {
		fillFencedFrame(args, req.FrameEpoch, g.cfg.Topology.Committed())
	}
	// The same two figures the writer prints (BUG-0965, BUG-1016): a dump's reads reach this text.
	args["v"], args["age"] = voterFigure(g.cfg.Topology), quorumAgeFigure(g.cfg.Lease)
	condition := refusalConditions[code]
	if code == cluster.CodeNotOwner {
		// A read is told what it was not given, not what was not written (BUG-0789).
		condition = cluster.CondNotOwnerRead
	}
	if _, dbKnown := g.cfg.Topology.Database(req.DBID); code == cluster.CodeNotFound && dbKnown {
		condition = bucketIDNotFound(args, req.BucketID)
	}
	if code == cluster.CodeSchemaNotCurrent {
		condition = fillSchemaNotCurrent(args, g.cfg.Schema, g.cfg.Topology, req.DBID, req.BucketID)
	}
	if code == cluster.CodeLeaseLapsed {
		// A read gets the read's own text: the figures are the same and a read wrote
		// nothing (BUG-0787).
		condition = fillLeaseLapsed(args, lease, g.cfg.Clock.BootNow(), g.cfg.Topology, true)
	}
	return &cluster.Error{Code: code, Message: code.Text(condition, args)}
}

// staleFieldRefusal is the answer to a forwarded read whose field this node's copy of the
// declaration does not hold (BUG-0789): the sender sent it against an older declaration, the
// read lost nothing, and sending it again once this node holds the declaration in force
// answers it, so the text says that instead of the write path's "retrying will not help".
func (g *ReadGate) staleFieldRefusal(req ReadRequest) error {
	return &cluster.Error{Code: cluster.CodeSchemaNotCurrent,
		Message: cluster.CodeSchemaNotCurrent.Text(cluster.CondSchemaNotCurrentRead, g.refusalArgs(req))}
}

func (g *ReadGate) quorumLost() bool {
	reporter, ok := g.cfg.Lease.(QuorumReporter)
	return ok && reporter.QuorumLost()
}
