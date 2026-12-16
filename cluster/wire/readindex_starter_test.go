package wire

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/transport"
)

// loginKey marks a waiter's context with its name, so the ask can tell which waiter started it.
type loginKey struct{}

// readIndexTestSeq is the state_seq the test leader reports as applied.
const readIndexTestSeq = 40

// TestALoginThatLeavesMidRoundFailsNoOtherAndKeepsTheControlConnection (final review F3): three
// logins share one read-index round over a real control connection; the one whose ask started the
// round leaves (its client hung up) while the leader is still in its quorum round. The other two
// still get the leader's read index, the leaver gets its own context's error at once, and the
// follower's control connection to the leader, which the lease renewer shares, is neither dropped
// nor redialed. Break: run the shared ask under the starter's context; red (the two others fail,
// and the next call on the control connection dials it again).
func TestALoginThatLeavesMidRoundFailsNoOtherAndKeepsTheControlConnection(t *testing.T) {
	verifying := make(chan struct{}, 1)
	release := make(chan struct{})
	var gated atomic.Bool
	var addrs sync.Map
	leader := newReadIndexControl(t, "b", &addrs, nil, func(context.Context) (uint64, error) {
		if gated.Load() {
			verifying <- struct{}{}
			<-release
		}
		return readIndexTestSeq, nil
	})
	var dials atomic.Int64
	follower := newReadIndexControl(t, "a", &addrs, &dials, nil)
	leaderLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := transport.ServeChannel(leaderLn, transport.ChannelControl, nil, leader.Handle)
	t.Cleanup(func() { _ = server.Close() })
	addrs.Store("b", leaderLn.Addr().String())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	starters := make(chan string, 1)
	ask := func(roundCtx context.Context) (int64, error) {
		starters <- roundCtx.Value(loginKey{}).(string)
		seq, err := follower.ReadIndex(roundCtx)
		return int64(seq), err
	}
	if _, err := follower.ReadIndex(ctx); err != nil {
		t.Fatalf("warming the control connection: %v", err)
	}

	// A round already runs, so the three logins park on it and share the next one.
	var flight readIndexFlight
	blockFirst := make(chan struct{})
	firstRunning := make(chan struct{})
	go func() {
		_, _ = flight.share(ctx, func(context.Context) (int64, error) {
			close(firstRunning)
			<-blockFirst
			return 0, nil
		})
	}()
	<-firstRunning
	gated.Store(true)
	type answer struct {
		name string
		seq  int64
		err  error
		at   time.Time
	}
	answers := make(chan answer, 3)
	cancels := map[string]context.CancelFunc{}
	var wg sync.WaitGroup
	for _, name := range []string{"x", "y", "z"} {
		loginCtx, loginCancel := context.WithCancel(context.WithValue(ctx, loginKey{}, name))
		cancels[name] = loginCancel
		defer loginCancel()
		wg.Add(1)
		go func() {
			defer wg.Done()
			seq, err := flight.share(loginCtx, ask)
			answers <- answer{name: name, seq: seq, err: err, at: time.Now()}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	close(blockFirst)

	starter := <-starters
	<-verifying
	cancels[starter]()
	time.Sleep(200 * time.Millisecond)
	released := time.Now()
	gated.Store(false)
	close(release)
	wg.Wait()
	close(answers)

	for got := range answers {
		switch {
		case got.name == starter && !errors.Is(got.err, context.Canceled):
			t.Errorf("the login that left got %d, %v; want its own context's error", got.seq, got.err)
		case got.name == starter && got.at.After(released):
			t.Errorf("the login that left was answered only after the round ended")
		case got.name != starter && (got.err != nil || got.seq != readIndexTestSeq):
			t.Errorf("login %s, which stayed, got %d, %v; want the leader's read index %d", got.name, got.seq, got.err, readIndexTestSeq)
		}
	}
	// The next call on the connection, as the lease renewer's would be.
	if _, err := follower.ReadIndex(ctx); err != nil {
		t.Fatalf("a call after the round: %v", err)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("the follower dialed the leader's control address %d times, want 1: a login that left dropped the connection the lease renewer shares", got)
	}
}

// newReadIndexControl is a control.Control for node id of a two-node test cluster led by "b",
// whose control addresses are in addrs. dials, when set, counts the handshakes it sends: one per
// connection it opens. readIndex, when set, answers READ_INDEX_REQ.
func newReadIndexControl(t *testing.T, id string, addrs *sync.Map, dials *atomic.Int64, readIndex func(context.Context) (uint64, error)) *control.Control {
	t.Helper()
	ctrl, err := control.New(control.Config{
		SelfID: id, StepDown: 2 * time.Second, Clock: bootclock.New(), Wall: wallClock,
		Committed: func() (uint64, uint64) { return 5, readIndexTestSeq },
		Term:      func() uint64 { return 2 },
		// No lowering in force and the barrier applied: the test is about the read-index round, so G1
		// and G2 never refuse.
		TermBarrierApplied: func() bool { return true },
		Lowering:           func() (int64, int64) { return readIndexTestSeq, 0 },
		State:              func() cluster.MemberState { return cluster.MemberActive },
		VerifyLeader:       func(context.Context) (time.Duration, error) { return time.Millisecond, nil },
		ReadIndex:          readIndex,
		Hello: func() transport.Handshake {
			if dials != nil {
				dials.Add(1)
			}
			return transport.Handshake{NodeID: id, Epoch: 5}
		},
		Leader:  func() (string, bool) { return "b", true },
		Members: func() []string { return []string{"a", "b"} },
		Addr: func(member string) (string, bool) {
			addr, ok := addrs.Load(member)
			if !ok {
				return "", false
			}
			return addr.(string), true
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctrl.Close() })
	return ctrl
}
