package wire

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The hard cases of BUG-1142's ticks in flight: a round that blocks on its peer while the renewer
// ticks over a scripted clock. The renewer must send one request per round, never lengthen the
// lease past what the grant justifies, and join the round's goroutine on every exit, including a
// cancelled context and a failed round.

// gateControl is a follower's control channel whose ask blocks until the test releases it.
type gateControl struct {
	clock *scriptClock

	mu    sync.Mutex
	lease machine.LeaseState
	nonce uint64
	ticks int
	asks  []time.Duration
	until []time.Duration // the lease's Until after every event

	entered  chan struct{} // closed when the first ask starts
	release  chan struct{} // the ask returns once this closes
	askErr   error         // what the released ask returns, if not nil
	waitCtx  bool          // the ask returns when its ctx ends instead of on release
	returned atomic.Bool   // the ask's call has returned
	leader   bool
}

func newGateControl(clock *scriptClock) *gateControl {
	return &gateControl{clock: clock, entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateControl) Tick(context.Context) machine.Tick {
	at := g.clock.BootNow()
	g.mu.Lock()
	g.ticks++
	g.mu.Unlock()
	return machine.Tick{At: at, Wall: at}
}

func (g *gateControl) Apply(ev machine.LeaseEvent, cfg machine.LeaseConfig) machine.LeaseDecision {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lease.Term = 3
	decision := g.lease.Apply(ev, cfg)
	g.until = append(g.until, g.lease.Until)
	return decision
}

func (g *gateControl) AskLeaseRound(ctx context.Context, _ machine.LeaseConfig, sentAt time.Duration) (machine.GrantReceived, control.LeaseRound, error) {
	defer g.returned.Store(true)
	g.mu.Lock()
	g.nonce++
	nonce := g.nonce
	g.asks = append(g.asks, sentAt)
	g.lease.SentAt, g.lease.Nonce = sentAt, nonce
	first := len(g.asks) == 1
	g.mu.Unlock()
	if first {
		close(g.entered)
	}
	if g.waitCtx {
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond) // sleep-lint:allow a call that is slow to notice its context, so a join that does not wait for it is caught
		return machine.GrantReceived{}, control.LeaseRound{}, ctx.Err()
	}
	<-g.release
	if g.askErr != nil {
		return machine.GrantReceived{}, control.LeaseRound{}, g.askErr
	}
	at := g.clock.BootNow()
	return machine.GrantReceived{At: at, Wall: at, Nonce: nonce, Epoch: 5, CommittedEpoch: 5, Term: 3, RTT: at - sentAt}, control.LeaseRound{}, nil
}

func (g *gateControl) IsLeader() bool { return g.leader }

func (g *gateControl) VerifyLeader() (time.Duration, error) {
	defer g.returned.Store(true)
	close(g.entered)
	<-g.release
	return time.Millisecond, nil
}

func (g *gateControl) Term() uint64 { return 3 }

func (g *gateControl) LeaderStateApplied() (bool, uint64) { return true, 0 }
func (g *gateControl) StateCovers(uint64) bool            { return true }
func (g *gateControl) AppliedFloor() uint64               { return 0 }
func (g *gateControl) CoversCommit() bool                 { return true }
func (g *gateControl) HandOver() (string, error)          { return "", nil }

// inflightRun is a renewer over g whose round ticks inFlight times while it blocks, each tick one
// heartbeat after the last on the scripted clock, and then waits for the round's end.
type inflightRun struct {
	r      *renewer
	g      *gateControl
	cancel context.CancelFunc
	ctx    context.Context
	cfg    machine.LeaseConfig
	ticked chan struct{} // closed once the ticks in flight are done
}

func newInflightRun(t *testing.T, g *gateControl, inFlight int) *inflightRun {
	t.Helper()
	cfg := machine.LeaseConfig{Heartbeat: 100 * time.Millisecond, StepDown: 2 * time.Second, Members: 3, WallClock: true}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	run := &inflightRun{g: g, cancel: cancel, ctx: ctx, cfg: cfg, ticked: make(chan struct{})}
	run.r = newRenewer(renewerDeps{
		Self: "a", Clock: g.clock, Control: g, Seat: g, Lease: &scriptQuorum{},
		Config:    func() machine.LeaseConfig { return cfg },
		Committed: func() uint64 { return 5 },
		Applied:   func() leaseApplied { return leaseApplied{StateSeq: 40} },
		Report:    func(error) {},
		Warn:      func(string) {},
	})
	run.r.freeze = newFreezeWatch(g.clock, time.Now)
	left := inFlight
	run.r.awaitRound = func(done <-chan struct{}, d time.Duration) bool {
		if left > 0 {
			left--
			g.clock.advance(d)
			if left == 0 {
				close(run.ticked)
			}
			return false
		}
		<-done
		return true
	}
	return run
}

// grant gives the gate a held lease, as a round before the slow one would have.
func (g *gateControl) grant(cfg machine.LeaseConfig) {
	at := g.clock.BootNow()
	g.lease.Term = 3
	g.lease.SentAt, g.lease.Nonce = at, 99
	g.lease.Apply(machine.GrantReceived{At: at, Wall: at, Nonce: 99, Epoch: 5, CommittedEpoch: 5, Term: 3, RTT: time.Millisecond}, cfg)
	g.lease.Apply(machine.Tick{At: at + time.Microsecond, Wall: at + time.Microsecond}, cfg)
	g.clock.advance(cfg.Heartbeat) // the next round is due, so its tick asks
}

// TestATickInFlightSendsNoSecondRequestAndExtendsNoLease: a follower's ask blocks for five ticks of
// a held lease. The ticks keep it valid but send nothing: one ask for the round. The grant that ends
// the round lasts step_down_ms less its own round trip from the round's start, and no tick in flight
// moved Until.
func TestATickInFlightSendsNoSecondRequestAndExtendsNoLease(t *testing.T) {
	g := newGateControl(&scriptClock{now: 10 * time.Second})
	run := newInflightRun(t, g, 5)
	g.grant(run.cfg)
	heldUntil := g.lease.Until
	go func() {
		<-run.ticked
		g.mu.Lock()
		for _, until := range g.until {
			if until != heldUntil {
				t.Errorf("a tick in flight moved the lease's Until from %v to %v", heldUntil, until)
			}
		}
		g.mu.Unlock()
		close(g.release)
	}()
	start := run.r.round(run.ctx, run.cfg)
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.asks) != 1 {
		t.Fatalf("one round with 5 ticks in flight sent %d asks (sentAt %v), want 1", len(g.asks), g.asks)
	}
	if g.ticks != 6 {
		t.Errorf("one round with 5 ticks in flight took %d ticks, want 6 (the round's own and 5 in flight)", g.ticks)
	}
	if !g.lease.Held {
		t.Errorf("the lease is not held after the grant that ended the round")
	}
	if limit := start + run.cfg.StepDown; g.lease.Until > limit {
		t.Errorf("the grant left the lease until %v, past the round's start %v plus step_down_ms (%v)", g.lease.Until, start, limit)
	}
}

// TestARoundIsJoinedWhenTheContextEnds: the ask returns only once its context ends, and late. The
// renewer's loop must not return before the ask's call has.
func TestARoundIsJoinedWhenTheContextEnds(t *testing.T) {
	g := newGateControl(&scriptClock{now: 10 * time.Second})
	g.waitCtx = true
	run := newInflightRun(t, g, 2)
	run.r.wait = func(ctx context.Context, d time.Duration) bool { g.clock.advance(d); return ctx.Err() == nil }
	go func() {
		<-run.ticked
		run.cancel()
	}()
	run.r.run(run.ctx)
	if !g.returned.Load() {
		t.Fatalf("the renewer returned on a cancelled context before the round's ask did")
	}
	if len(g.asks) != 1 {
		t.Errorf("the cancelled round sent %d asks, want 1", len(g.asks))
	}
}

// TestALeaderRoundIsJoinedWhenTheContextEnds: VerifyLeader ignores the context. With the context
// cancelled during ticks in flight, the renewer still waits for VerifyLeader to return.
func TestALeaderRoundIsJoinedWhenTheContextEnds(t *testing.T) {
	g := newGateControl(&scriptClock{now: 10 * time.Second})
	g.leader = true
	run := newInflightRun(t, g, 0)
	run.r.awaitRound = awaitTimer
	returned := make(chan struct{})
	go func() {
		run.r.run(run.ctx)
		close(returned)
	}()
	<-g.entered
	run.cancel()
	select {
	case <-returned:
		t.Fatalf("the renewer returned on a cancelled context while VerifyLeader was still running")
	case <-time.After(300 * time.Millisecond):
	}
	close(g.release)
	<-returned
	if !g.returned.Load() {
		t.Fatalf("VerifyLeader had not returned when the renewer did")
	}
}

// TestAFailedRoundIsJoinedAndAsksOnce: an ask that fails after ticks in flight is joined, sent once,
// and leaves no lease the failure did not have.
func TestAFailedRoundIsJoinedAndAsksOnce(t *testing.T) {
	g := newGateControl(&scriptClock{now: 10 * time.Second})
	g.askErr = errors.New("leader unreachable")
	run := newInflightRun(t, g, 3)
	g.grant(run.cfg)
	heldUntil := g.lease.Until
	go func() {
		<-run.ticked
		close(g.release)
	}()
	run.r.round(run.ctx, run.cfg)
	if !g.returned.Load() {
		t.Fatalf("round returned before the failed ask did")
	}
	if len(g.asks) != 1 {
		t.Errorf("a failed round with 3 ticks in flight sent %d asks, want 1", len(g.asks))
	}
	if g.lease.Until != heldUntil {
		t.Errorf("a failed round moved the lease's Until from %v to %v", heldUntil, g.lease.Until)
	}
}
