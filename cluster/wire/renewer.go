package wire

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// renewer is the lease renewer on a goroutine of its own: each round is a tick, then the leader's
// own quorum round or a follower's ask, and the next round starts one heartbeat after this one
// started, or at once when the round ran longer. Nothing else the node does in a supervisor step
// delays a renewal.
//
// It also writes the lapse line (lease_trace.go): the gap record, the lapse snapshot and the line
// are read and written by this goroutine alone; the freeze watchdog has a lock of its own.
//
// Cost: one goroutine per node and the fixed records below; nothing per database, slot, pair or
// bucket. A round reads the member count, so a membership change costs it nothing.
type renewer struct {
	self      string
	clock     bootclock.Clock
	ctrl      leaseControl
	seat      leaseSeat
	lease     quorumStamp
	config    func() machine.LeaseConfig
	committed func() uint64
	applied   func() leaseApplied
	report    func(error)
	warn      func(string)
	renewed   func(LeaseRenewal)
	// grantorApplied hands a grant's reply state_seq and receipt time to the handoff's anchor
	// (Handoff.NoteGrantorApplied).
	grantorApplied func(seq int64, at time.Duration)
	// wait sleeps d or until ctx ends, and says whether ctx is still live. It is a field so a test
	// can drive the pacing over a scripted clock.
	wait func(ctx context.Context, d time.Duration) bool
	// awaitRound waits up to d for done to close and says whether it did. It is a field so a test
	// can run a round to its end without the ticks in flight.
	awaitRound func(done <-chan struct{}, d time.Duration) bool

	trace   gapTrace
	lastGap gapRecord
	lapse   lapseSnapshot
	// notRenewedSaid says the round that renewed nothing for G2-self or the activation rule was
	// logged since the last renewal: one line per lapse.
	notRenewedSaid bool
	// barrierStall is the term in which this leader's FSM stopped covering what the cluster
	// committed and since when (boot clock), and whether the stall was logged: one line per stall.
	barrierStall barrierStall
	// stall is the run of consecutive own rounds refused because the FSM did not cover what the
	// cluster committed, and handOver the leadership handover it may start (BUG-1200).
	stall    applyStall
	handOver stallHandOver
	// counts counts own rounds, their refusals and the handovers, for a test; nothing exports
	// them as a metric.
	counts *leaderStateCounts
	freeze *freezeWatch
	deltas *runtimeDeltas
	limit  lapseLimiter
}

// lapseSnapshot is what the renewer knew when it first saw a lapse begin, kept until the lapse
// ends and the line is written.
type lapseSnapshot struct {
	open   bool
	gap    gapRecord
	leader bool
	err    string
}

// leaseControl is the part of the control channel the renewer drives: *control.Control.
type leaseControl interface {
	Tick(ctx context.Context) machine.Tick
	Apply(ev machine.LeaseEvent, cfg machine.LeaseConfig) machine.LeaseDecision
	AskLeaseRound(ctx context.Context, cfg machine.LeaseConfig, sentAt time.Duration) (machine.GrantReceived, control.LeaseRound, error)
}

// leaseSeat is the node's Raft seat as the renewer sees it: *cluster.Raft.
type leaseSeat interface {
	IsLeader() bool
	VerifyLeader() (time.Duration, error)
	Term() uint64
	// LeaderStateApplied reports, without waiting, whether this leader's FSM covers what the
	// cluster committed: its term's barrier and the commit index, and when it does not, the log
	// index it is missing, 0 while the barrier is unapplied (cluster.Raft.LeaderStateMissing).
	LeaderStateApplied() (applied bool, missing uint64)
	// StateCovers reports whether the FSM holds log index target (cluster.Raft.StateCovers).
	StateCovers(target uint64) bool
	// AppliedFloor is the highest log index the FSM holds, 0 once diverged (cluster.Raft.AppliedFloor).
	AppliedFloor() uint64
	// CoversCommit reports whether the FSM covers the commit index read now (cluster.Raft.CoversCommit).
	CoversCommit() bool
	// HandOver gives leadership to another voter and names it, empty when nobody took over; it
	// returns within its own bound (cluster.Raft.HandOver).
	HandOver() (successor string, err error)
}

// quorumStamp is what a renewal tells the node's lease beside the machine: *controlLease.
type quorumStamp interface {
	// noteQuorum records a confirmed voter majority, dated at the start of the round that confirmed
	// it, and the heartbeat that round ran under.
	noteQuorum(start, heartbeat time.Duration)
	confirmEpoch(epoch uint64, sentAt time.Duration)
}

// renewerDeps is everything a renewer reads from the node around it.
type renewerDeps struct {
	Self      string
	Clock     bootclock.Clock
	Control   leaseControl
	Seat      leaseSeat
	Lease     quorumStamp
	Config    func() machine.LeaseConfig
	Committed func() uint64
	// Applied reads the node's applied state once (Node.leaseApplied).
	Applied func() leaseApplied
	Report  func(error)
	Warn    func(string)
	// Renewed, when set, is told of every renewal the lease accepts (ClusterOptions.OnLeaseRenewal).
	Renewed func(LeaseRenewal)
	// GrantorApplied, when set, takes anchor (a): a grant's reply state_seq and its receipt time.
	GrantorApplied func(seq int64, at time.Duration)
	// NoStallHandOver keeps a stalled leader leading (ClusterOptions.NoStallHandOver).
	NoStallHandOver bool
	// Counts, when set, receives the renewer's own-round counts; nil keeps them private.
	Counts *leaderStateCounts
}

// leaseApplied is what a renewal round reads of the node's applied state, in one read: its
// state_seq and the state_seq of the latest lowering of the stop bound it remembers
// (cluster.ClusterState.PriorStopBoundSeq, 0 when none).
type leaseApplied struct {
	StateSeq, LoweredSeq int64
	// SelfServing is this node's own row serving (active or leaving) in that state, and OwnChangeSeq
	// the latest state_seq at which it changed (ownRowWatch): the activation rule reads both.
	SelfServing  bool
	OwnChangeSeq int64
}

// leaseActivationRefusal is the activation rule: a round
// renews nothing when (i) its lease settings predate the latest change of this node's own row
// between serving and not serving, or (ii) they show this node not serving while the applied state
// shows it serving, the moment between the apply of an activation and onApply for it. It returns
// the reason, or "" when the round may renew. It never marks the node behind.
func leaseActivationRefusal(cfg machine.LeaseConfig, applied leaseApplied) string {
	switch {
	case cfg.StateSeq < applied.OwnChangeSeq:
		return fmt.Sprintf("round not renewed: lease settings at state_seq %d predate this node's own state change at %d", cfg.StateSeq, applied.OwnChangeSeq)
	case !cfg.Serving && applied.SelfServing:
		return fmt.Sprintf("round not renewed: lease settings at state_seq %d show this node not serving, and its applied state at %d shows it serving", cfg.StateSeq, applied.StateSeq)
	}
	return ""
}

// LeaseRenewal is one renewal a node's lease accepted, as ClusterOptions.OnLeaseRenewal reports it.
type LeaseRenewal struct {
	// Own is the leader's own quorum round; false is a follower's grant.
	Own bool
	// At is when the renewal was accepted, on the node's boot clock.
	At time.Duration
	// StepDown is the round's step_down_ms: the lease's length, counted from the round's start.
	StepDown time.Duration
	// SettingsSeq is the state_seq the round's lease settings were read from.
	SettingsSeq int64
	// GrantStateSeq is the grant's reply envelope state_seq; for an own round, the state_seq the
	// leader had applied at the round's end.
	GrantStateSeq int64
}

// defaultLeaseHeartbeat is the pacing before a configuration names heartbeat_ms: the default.
const defaultLeaseHeartbeat = 100 * time.Millisecond

func newRenewer(deps renewerDeps) *renewer {
	return &renewer{
		self: deps.Self, clock: deps.Clock, ctrl: deps.Control, seat: deps.Seat, lease: deps.Lease,
		config: deps.Config, committed: deps.Committed, applied: deps.Applied, report: deps.Report, warn: deps.Warn, renewed: deps.Renewed,
		grantorApplied: deps.GrantorApplied, handOver: stallHandOver{off: deps.NoStallHandOver, results: make(chan handOverResult, 1)}, counts: countsOrNew(deps.Counts),
		wait: waitTimer, awaitRound: awaitTimer, freeze: newFreezeWatch(deps.Clock, time.Now), deltas: newRuntimeDeltas(),
	}
}

// waitTimer is the real wait: a timer of d, ended early by ctx.
func waitTimer(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// awaitTimer is the real awaitRound: a timer of d, ended early when done closes. A d that has
// already passed only looks at done.
func awaitTimer(done <-chan struct{}, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// heartbeatOf is the pacing of cfg.
func heartbeatOf(cfg machine.LeaseConfig) time.Duration {
	if cfg.Heartbeat > 0 {
		return cfg.Heartbeat
	}
	return defaultLeaseHeartbeat
}

// run renews until ctx ends. A node of one member holds no lease, and a node whose settings are not
// known yet (Members 0) has no round to run: both are polled at the default heartbeat.
func (r *renewer) run(ctx context.Context) {
	// A handover in flight returns within its own bound; the renewer's exit waits for it so no
	// goroutine outlives it.
	defer r.handOver.wg.Wait()
	for ctx.Err() == nil {
		cfg := r.config()
		if cfg.Members <= 1 {
			if !r.wait(ctx, defaultLeaseHeartbeat) {
				return
			}
			continue
		}
		r.trace.phase(phWake, r.clock.BootNow())
		start := r.round(ctx, cfg)
		ended := r.clock.BootNow()
		r.trace.phase(phRound, ended)
		// Paced from the round's start on the lease clock: a round longer than the heartbeat is
		// followed by the next at once, never by a further heartbeat of sleep.
		left := start + heartbeatOf(cfg) - ended
		if left <= 0 {
			continue
		}
		if !r.wait(ctx, left) {
			return
		}
		r.trace.slept(left, false, r.clock.BootNow())
	}
}

// round is one renewal: the tick, then the leader's own quorum round or a follower's ask when the
// machine says one is due. It returns the tick's reading, the round's start.
func (r *renewer) round(ctx context.Context, cfg machine.LeaseConfig) time.Duration {
	tick := r.ctrl.Tick(ctx)
	r.closeGap(tick.At)
	r.collectHandOver()
	decision := r.ctrl.Apply(tick, cfg)
	leader := r.seat.IsLeader()
	r.noteDecision(decision, leader, false, cfg)
	if leader {
		r.ownRound(ctx, tick.At, cfg)
		return tick.At
	}
	// A stuck run belongs to one term of leadership: a node that leads again starts a new run, and
	// its new stall gets its own no-successor line.
	r.stall = applyStall{}
	if decision.SendRequest {
		r.ask(ctx, tick.At, cfg)
	}
	return tick.At
}

// ownRound is the leader's own quorum round. Its lease counts from the round's start: the RTT it
// reports is the whole time since the tick, or VerifyLeader's own measure if that is longer. The
// quorum age counts from the same start (BUG-1012).
//
// A leader whose FSM does not cover what the cluster committed (its term's barrier, then the
// commit index) runs no round at all, and its lease stands until it expires. The check comes
// before the epoch is read. One whose round ran on lease settings older than the latest lowering
// of the stop bound in its applied state renews nothing either (G2-self). Both are the lease rules
// for a lowering. A failed round is still applied: it only voids.
func (r *renewer) ownRound(ctx context.Context, start time.Duration, cfg machine.LeaseConfig) {
	r.counts.rounds.Add(1)
	stateApplied, missing := r.seat.LeaderStateApplied()
	if !stateApplied {
		r.counts.refused.Add(1)
		if missing == 0 {
			r.counts.refusedBarrier.Add(1)
		}
		r.noteBarrierStall(start, cfg)
		r.noteStuckRound(start, missing)
		return
	}
	r.barrierStall = barrierStall{}
	r.stall = applyStall{}
	verifying := r.clock.BootNow()
	var took time.Duration
	var err error
	r.inFlight(ctx, start, true, cfg, func() { took, err = r.seat.VerifyLeader() })
	ended := r.clock.BootNow()
	r.trace.cur.Round = roundSplit{Leader: true, Grantor: ended - verifying}
	if err == nil {
		r.lease.noteQuorum(start, cfg.Heartbeat)
		r.lease.confirmEpoch(r.committed(), start)
		r.forgetRoundError()
	} else if r.keepRoundError(err) {
		r.report(err) // once per lapse: a cut leader fails every round until it is healed
	}
	applied := r.applied()
	if err == nil && applied.LoweredSeq != 0 && cfg.StateSeq < applied.LoweredSeq {
		r.sayNotRenewed(fmt.Sprintf("own round not renewed: this leader's lease settings are at state_seq %d, behind the lowering at %d", cfg.StateSeq, applied.LoweredSeq))
		return
	}
	if refusal := leaseActivationRefusal(cfg, applied); err == nil && refusal != "" {
		r.sayNotRenewed(refusal)
		return
	}
	own := r.ctrl.Apply(machine.OwnQuorum{
		At: ended, CommittedEpoch: r.committed(), Term: r.seat.Term(), OK: err == nil, RTT: max(ended-start, took),
	}, cfg)
	r.noteDecision(own, true, true, cfg)
	if own.Renewed {
		r.noteRenewal(LeaseRenewal{Own: true, At: ended, StepDown: cfg.StepDown, SettingsSeq: cfg.StateSeq, GrantStateSeq: applied.StateSeq})
	}
}

// noteRenewal tells the node's lease trace, if any, of an accepted renewal, and lets the next
// round that renews nothing say why again.
func (r *renewer) noteRenewal(renewal LeaseRenewal) {
	r.notRenewedSaid = false
	if r.renewed != nil {
		r.renewed(renewal)
	}
}

// barrierStall is a leader's wait for its FSM to cover what the cluster committed, as the renewer
// tracks it.
type barrierStall struct {
	term  uint64
	since time.Duration
	said  bool
}

// noteBarrierStall records a round skipped by G1 and, once the stall has lasted step_down_ms (every
// lease granted before it has run out by then, so the ring serves nothing under a lease), writes one
// warn line for it. An apply normally follows its commit within a round, so a shorter wait is not
// worth a line.
func (r *renewer) noteBarrierStall(at time.Duration, cfg machine.LeaseConfig) {
	term := r.seat.Term()
	if r.barrierStall.term != term || r.barrierStall.since == 0 {
		r.barrierStall = barrierStall{term: term, since: at}
	}
	stalled := at - r.barrierStall.since
	if r.barrierStall.said || stalled < cfg.StepDown {
		return
	}
	r.barrierStall.said = true
	r.warn(fmt.Sprintf("%s leads term %d and its state machine has not applied everything the cluster committed for %v, so it grants no lease and renews none, and no node serves under a lease until it does (a slow disk or a stalled apply). Check this node's disk and its raft apply index",
		r.self, term, stalled.Round(time.Millisecond)))
}

// sayNotRenewed logs why a round renewed nothing, once until the lease is renewed again.
func (r *renewer) sayNotRenewed(cause string) {
	if r.notRenewedSaid {
		return
	}
	r.notRenewedSaid = true
	r.warn(r.self + ": " + cause)
}

// ask is a follower's lease request, sent with the round's tick reading as its sentAt.
func (r *renewer) ask(ctx context.Context, start time.Duration, cfg machine.LeaseConfig) {
	askCtx, cancel := context.WithTimeout(ctx, cfg.StepDown)
	defer cancel()
	var grant machine.GrantReceived
	var round control.LeaseRound
	var err error
	r.inFlight(ctx, start, false, cfg, func() { grant, round, err = r.ctrl.AskLeaseRound(askCtx, cfg, start) })
	r.trace.cur.Round = roundSplit{Grantor: round.Grantor, TurnWait: round.Turn.Waited, TurnHolder: transport.HolderName(round.Turn.Holder)}
	if err != nil {
		// The next round asks again; a node with no lease refuses writes by itself.
		r.keepRoundError(err)
		r.report(err)
		return
	}
	r.forgetRoundError()
	// Anchor (a): the grant's receipt proves its grantor enforces G2 for every state up to its reply
	// state_seq, whatever this node does with the grant.
	if r.grantorApplied != nil && round.GrantStateSeq > 0 {
		r.grantorApplied(round.GrantStateSeq, grant.At)
	}
	if refusal := leaseActivationRefusal(cfg, r.applied()); refusal != "" {
		r.sayNotRenewed(refusal)
		return
	}
	accepted := r.ctrl.Apply(grant, cfg)
	r.noteDecision(accepted, false, true, cfg)
	if accepted.Renewed {
		r.noteRenewal(LeaseRenewal{At: grant.At, StepDown: cfg.StepDown, SettingsSeq: cfg.StateSeq, GrantStateSeq: round.GrantStateSeq})
	}
	if accepted.Valid && !accepted.Behind {
		r.lease.confirmEpoch(grant.Epoch, start)
	}
	r.lease.noteQuorum(start, cfg.Heartbeat)
}

// inFlight runs call, the part of a round that waits on a peer, on a goroutine of its own and
// ticks the lease once a heartbeat until it returns (BUG-1142). The tick-gap rule is there to
// catch this process not running; a tick that waited for the round would void the lease for a
// slow peer instead, which the expiry rule already covers: a grant's lease is shortened by its own
// round trip, and the leader's counts from the round's start. A process that is itself stalled
// ticks late here too and still lapses. A tick in flight never starts a second request. call ends
// when ctx does (the ask's context is derived from it, and VerifyLeader is bounded by Raft), and
// inFlight returns only once call has.
func (r *renewer) inFlight(ctx context.Context, start time.Duration, leader bool, cfg machine.LeaseConfig, call func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()
	next := start + heartbeatOf(cfg)
	for !r.awaitRound(done, next-r.clock.BootNow()) {
		if ctx.Err() != nil {
			<-done
			return
		}
		next = r.tickInFlight(ctx, leader, cfg) + heartbeatOf(cfg)
	}
}

// tickInFlight is a tick taken while a round is in flight: the gap it closes is the round's time
// so far, and its decision is noted like any tick's. Its request flag is ignored, since the round
// in flight is the request. It returns the tick's reading.
func (r *renewer) tickInFlight(ctx context.Context, leader bool, cfg machine.LeaseConfig) time.Duration {
	tick := r.ctrl.Tick(ctx)
	r.trace.phase(phRound, tick.At)
	r.trace.cur.Round.Leader = leader
	r.closeGap(tick.At)
	r.noteDecision(r.ctrl.Apply(tick, cfg), leader, false, cfg)
	return tick.At
}

// keepRoundError remembers the first error of a failed round for the lapse line and says whether
// it was the first since the last good round.
func (r *renewer) keepRoundError(err error) bool {
	if r.lapse.err != "" {
		return false
	}
	r.lapse.err = err.Error()
	return true
}

// forgetRoundError drops the error of an earlier failed round that no lapse followed, so it is
// not written into the line of a later one.
func (r *renewer) forgetRoundError() {
	if !r.lapse.open {
		r.lapse.err = ""
	}
}

// closeGap closes the gap that ends at the tick read at at, and notes what the process and the
// runtime did inside it.
func (r *renewer) closeGap(at time.Duration) {
	gap, had := r.trace.tick(at)
	sched, gcPause := r.deltas.read()
	if !had {
		return
	}
	gap.SchedLat, gap.GCPause = sched, gcPause
	r.lastGap = gap
}

// noteDecision keeps the first sight of a lapse, and when a decision ends one writes its line.
// It reads the lease decision and writes nothing back to the lease. afterRound is true for a
// decision the round just produced.
func (r *renewer) noteDecision(decision machine.LeaseDecision, leader, afterRound bool, cfg machine.LeaseConfig) {
	switch {
	case !decision.Valid && !r.lapse.open:
		r.lapse.open, r.lapse.leader = true, leader
		r.lapse.gap = lapseGap(r.lastGap, r.trace.cur.Round, r.clock.BootNow()-r.trace.mark, afterRound)
	case decision.Ended:
		if r.lapse.open && decision.Cause != machine.LapseNeverHeld {
			r.writeLapseLine(decision, cfg)
		}
		r.lapse = lapseSnapshot{}
	}
}

// writeLapseLine writes the one line of a lapse that has just ended, within the cap.
func (r *renewer) writeLapseLine(decision machine.LeaseDecision, cfg machine.LeaseConfig) {
	now := r.clock.BootNow()
	ok, dropped := r.limit.allow(now)
	if !ok {
		return
	}
	gap := r.lapse.gap
	phase, took := gap.Longest()
	// The freeze is read now, not at the tick: after a stall the tick can come before the watchdog's
	// first wake has recorded it.
	freeze := r.freeze.longestOverlap(gap.From, gap.To)
	role := "follower"
	if r.lapse.leader {
		role = "leader"
	}
	r.warn(lapseLine{
		Node: r.self, Role: role, Cause: decision.Cause.String(), Follower: !gap.Round.Leader,
		Began: time.Now().Add(-(now - decision.LapsedAt)), Lasted: now - decision.LapsedAt,
		Gap: gap.Gap, Round: gap.Phase[phRound], Grantor: gap.Round.Grantor, TurnWait: gap.Round.TurnWait, TurnHolder: gap.Round.TurnHolder,
		PhaseMax: phase.String(), PhaseMaxTook: took, PreTick: gap.PreTick(), Sleep: gap.Phase[phSleep], WakeCut: gap.WakeCut,
		Unaccounted: gap.Unaccounted, Freeze: freeze, TickLate: gap.Gap > cfg.TickGapLimit(), GCPauseMax: gap.GCPause, SchedLatMax: gap.SchedLat,
		VerifyErr: r.lapse.err, Dropped: dropped,
	}.String())
}

// stallHandOverRounds is k: a leader whose own rounds are refused this many times in a row, by an
// FSM that has not moved, hands leadership over (500 ms at heartbeat_ms 100, well inside
// step_down_ms 2000, so a successor can grant before the ring's leases run out).
const stallHandOverRounds = 5

// stallHandOverCooldown spaces a node's handover attempts: if every voter stalls alike, leadership
// moves at most once per node in this time and the ring keeps refusing, which is safe.
const stallHandOverCooldown = 10 * time.Second

// applyStall is a stuck run: the consecutive own rounds of one term refused by an FSM that has not
// covered the log index the run's first refusal recorded as missing (0 while the term's barrier is
// unapplied). A refusal in another term starts a new run, so leadership lost and won again in an idle
// ring, where the floor has not moved, does not add to the old run (BUG-1200). A refusal after the
// FSM covered that index starts a new run at the new one, so an FSM that is busy but moving never
// hands over. While the barrier is unapplied there is no index to wait for, so the run restarts when
// the applied floor rises instead: a new leader still applying older terms' entries is slow, not
// stalled. One whose FSM already covers the commit index is waiting for its barrier to commit, not
// stalled, and its refusals are not in any run (settled).
type applyStall struct {
	term   uint64
	rounds int
	target uint64
	// floor is the FSM's applied floor at the run's last refusal, read only while target is 0.
	floor uint64
	// warned says the no-successor line was written for this stall.
	warned bool
}

// stallHandOver is the single handover a stalled leader may have in flight.
type stallHandOver struct {
	off       bool
	running   bool
	attempted bool
	// term is the term the handover in flight was started in.
	term uint64
	// lastAt is the boot clock reading of the last attempt, for the cooldown.
	lastAt  time.Duration
	results chan handOverResult
	wg      sync.WaitGroup
}

// handOverResult is what one handover returned.
type handOverResult struct {
	successor string
	err       error
}

// leaderStateCounts counts a node's own lease rounds as leader, those the G1 check refused, the
// longest run of refusals by an FSM that did not move, and the handovers started. A test reads them
// (Node.LeaderStateCountsForTest); nothing exports them as a metric.
type leaderStateCounts struct {
	rounds, refused, handOvers atomic.Uint64
	// refusedBarrier is the part of refused with no missing index: the term's barrier not yet
	// applied (after a change of leader) or a log read that failed.
	refusedBarrier atomic.Uint64
	longestRun     atomic.Int64
}

// countsOrNew is counts, or fresh counts when nil.
func countsOrNew(counts *leaderStateCounts) *leaderStateCounts {
	if counts == nil {
		return &leaderStateCounts{}
	}
	return counts
}

// noteStuckRound counts a refused own round into the stuck run and, at k, starts a handover.
//
// A barrier-phase refusal while the FSM already covers the commit index ends the run and counts
// nothing: the barrier is waiting to commit, for followers a successor would meet too, so a
// handover cannot help.
func (r *renewer) noteStuckRound(at time.Duration, missing uint64) {
	if missing == 0 && r.seat.CoversCommit() {
		r.stall = applyStall{}
		return
	}
	s := &r.stall
	term := r.seat.Term()
	var floor uint64
	if missing == 0 {
		floor = r.seat.AppliedFloor()
	}
	switch {
	case s.rounds == 0 || s.term != term:
		*s = applyStall{term: term, rounds: 1, target: missing, floor: floor}
	case missing != 0 && r.seat.StateCovers(s.target):
		// The FSM moved past what the run was waiting for: a new run, at the new target.
		s.rounds, s.target = 1, missing
	case missing == 0 && floor > s.floor:
		// The barrier is unapplied but the FSM applied more since the last refusal: a new run.
		s.rounds, s.target, s.floor = 1, 0, floor
	default:
		s.rounds++
	}
	if int64(s.rounds) > r.counts.longestRun.Load() {
		r.counts.longestRun.Store(int64(s.rounds))
	}
	if s.rounds >= stallHandOverRounds {
		r.startHandOver(at)
	}
}

// startHandOver starts the handover on a goroutine of its own, unless one runs, the cooldown has
// not passed or the node keeps leadership by option. The renewer never waits for it.
func (r *renewer) startHandOver(at time.Duration) {
	h := &r.handOver
	if h.off || h.running || (h.attempted && at-h.lastAt < stallHandOverCooldown) {
		return
	}
	h.running, h.attempted, h.lastAt, h.term = true, true, at, r.stall.term
	r.counts.handOvers.Add(1)
	r.warn(fmt.Sprintf("%s leads the cluster and its state machine has not applied what the cluster committed for %d lease rounds in a row, so it grants no lease; it hands leadership to another voter",
		r.self, r.stall.rounds))
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		successor, err := r.seat.HandOver()
		h.results <- handOverResult{successor: successor, err: err}
	}()
}

// collectHandOver takes the result of a finished handover, if any, and writes the no-successor
// line once per stall, only while this node still leads the term the handover started in: HandOver
// names nobody, with no error, on a node that no longer leads, which keeps nothing.
func (r *renewer) collectHandOver() {
	select {
	case done := <-r.handOver.results:
		r.handOver.running = false
		if done.successor != "" || r.stall.warned || !r.seat.IsLeader() || r.seat.Term() != r.handOver.term {
			return
		}
		r.stall.warned = true
		cause := "no other voter could be elected"
		if done.err != nil {
			cause = done.err.Error()
		}
		r.warn(fmt.Sprintf("%s could not hand leadership over while its state machine is stalled (%s): it keeps leading and refuses every lease until its state machine catches up, and tries again in %v. Restart this node; check its disk",
			r.self, cause, stallHandOverCooldown))
	default:
	}
}
