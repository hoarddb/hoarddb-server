package wire

import (
	"context"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// renewer is the lease renewer of conventions section 15 on a goroutine of its own (spec
// lease-renewer-cadence R3): each round is a tick, then the leader's own quorum round or a
// follower's ask, and the next round starts one heartbeat after this one started, or at once when
// the round ran longer. Nothing else the node does in a supervisor step delays a renewal.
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
	// (Handoff.NoteGrantorApplied, alter-cluster-settings-spec.md 8.2 (a)).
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
	// barrierStall is the term whose barrier this leader has not applied and since when (boot
	// clock), and whether the stall was logged: one line per stall (G1).
	barrierStall barrierStall
	freeze       *freezeWatch
	deltas       *runtimeDeltas
	limit        lapseLimiter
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
	// TermBarrierApplied reports, without waiting, whether this leader applied its term's barrier.
	TermBarrierApplied() bool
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
		grantorApplied: deps.GrantorApplied,
		wait:           waitTimer, awaitRound: awaitTimer, freeze: newFreezeWatch(deps.Clock, time.Now), deltas: newRuntimeDeltas(),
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
	decision := r.ctrl.Apply(tick, cfg)
	leader := r.seat.IsLeader()
	r.noteDecision(decision, leader, false, cfg)
	if leader {
		r.ownRound(ctx, tick.At, cfg)
	} else if decision.SendRequest {
		r.ask(ctx, tick.At, cfg)
	}
	return tick.At
}

// ownRound is the leader's own quorum round. Its lease counts from the round's start (R1): the RTT
// it reports is the whole time since the tick, or VerifyLeader's own measure if that is longer.
// The quorum age counts from the same start (BUG-1012).
//
// A leader that has not applied its term's barrier runs no round at all, and its lease stands until
// it expires (G1); one whose round ran on lease settings older than the latest lowering of the stop
// bound in its applied state renews nothing either (G2-self). Both are the lease rules for a
// lowering. A failed round is still applied: it only voids.
func (r *renewer) ownRound(ctx context.Context, start time.Duration, cfg machine.LeaseConfig) {
	if !r.seat.TermBarrierApplied() {
		r.noteBarrierStall(start, cfg)
		return
	}
	r.barrierStall = barrierStall{}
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

// barrierStall is a leader's wait for its term's barrier, as the renewer tracks it.
type barrierStall struct {
	term  uint64
	since time.Duration
	said  bool
}

// noteBarrierStall records a round skipped by G1 and, once the stall has lasted step_down_ms (every
// lease this leader's predecessors granted has run out by then, so the ring serves nothing under a
// lease), writes one warn line for it. A barrier normally applies within one commit, so a shorter
// wait is not worth a line.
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
	r.warn(fmt.Sprintf("%s has not applied its term's barrier %v after it was elected leader of term %d, so it grants no lease and renews none, and no node serves under a lease until it does: its state machine is behind what the leaders before it committed (a slow disk or a stalled apply). Check this node's disk and its raft apply index",
		r.self, stalled.Round(time.Millisecond), term))
}

// sayNotRenewed logs why a round renewed nothing, once until the lease is renewed again.
func (r *renewer) sayNotRenewed(cause string) {
	if r.notRenewedSaid {
		return
	}
	r.notRenewedSaid = true
	r.warn(r.self + ": " + cause)
}

// ask is a follower's lease request, sent with the round's tick reading as its sentAt (R4).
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
