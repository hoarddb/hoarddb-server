package peer

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// deadlineFirstCtx is a caller's context at the moment the bug needs: its deadline has been
// handed to the socket and has passed, and the context's own timer has not run yet, so Err is
// still nil. Both timers are set for the same instant and the socket's often fires first, more
// often on a host short of CPU; this context makes that order certain instead of likely.
type deadlineFirstCtx struct {
	context.Context
	deadline time.Time
}

func (c deadlineFirstCtx) Deadline() (time.Time, bool) { return c.deadline, true }

// TestACallThatEndsOnItsCallersDeadlineDoesNotPutThePeerInBackoff is BUG-1032. Handoff.Tick gives
// its position batches 100 ms and its pairs 250 ms, and on a loaded host those calls end on that
// deadline every Tick. Call read the socket's "i/o timeout" as the peer failing whenever the
// context had not been marked done yet, and started the lane's backoff: every later call to a
// healthy peer on that lane (position batches, HANDOFF_READY, catch-up source queries) was
// refused at once for up to 2 s, again after each such Tick, and a restarted member's held pairs
// stayed held for minutes. A caller that gave up says nothing about the peer.
// [BREAK: in Network.Call, drop the callerDeadlinePassed case]
func TestACallThatEndsOnItsCallersDeadlineDoesNotPutThePeerInBackoff(t *testing.T) {
	idA, idB := peerTestIdentity(t), peerTestIdentity(t)
	addrs := map[string]string{}
	lookup := func(id string) (string, bool) { addr, ok := addrs[id]; return addr, ok }
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	a := peerTestNode(t, "a", idA, []string{idB.fp}, lookup, nil)
	b := peerTestNode(t, "b", idB, []string{idA.fp}, lookup, func(cfg *Config) {
		cfg.Data = func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			if string(req.Body) == "slow" {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return &transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: req.Env.Kind}, Body: req.Body}, nil
		}
	})
	addrs["a"], addrs["b"] = a.addr, b.addr

	if _, err := a.net.Call(peerCtx(t), "b", transport.ChannelData, LaneMain, peerWrite(0x03, "first")); err != nil {
		t.Fatalf("the first call, which opens the connection: %v", err)
	}
	impatient := deadlineFirstCtx{Context: context.Background(), deadline: time.Now().Add(50 * time.Millisecond)}
	_, err := a.net.Call(impatient, "b", transport.ChannelData, LaneMain, peerWrite(0x03, "slow"))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a call whose peer is still working at the caller's deadline: %v, want the socket's deadline error", err)
	}
	reply, err := a.net.Call(peerCtx(t), "b", transport.ChannelData, LaneMain, peerWrite(0x03, "next"))
	if errors.Is(err, ErrBackoff) {
		t.Fatalf("the call after one that ended on its caller's deadline was refused without being sent: %v. b answered every call it was given time for, so its lane must not be in backoff", err)
	}
	if err != nil || string(reply.Body) != "next" {
		t.Fatalf("the call after one that ended on its caller's deadline: %q, %v", reply.Body, err)
	}
}

// TestACallThatFailsBeforeItsCallersDeadlineStillStartsTheBackoff: only the caller's own deadline
// is excused. A peer that cannot be dialed fails the call while the caller still has time, and
// that is the peer's failure whatever deadline the caller carried.
func TestACallThatFailsBeforeItsCallersDeadlineStillStartsTheBackoff(t *testing.T) {
	idA := peerTestIdentity(t)
	a := peerTestNode(t, "a", idA, nil, func(string) (string, bool) { return "127.0.0.1:1", true }, nil)
	patient := deadlineFirstCtx{Context: context.Background(), deadline: time.Now().Add(time.Minute)}
	if _, err := a.net.Call(patient, "b", transport.ChannelData, LaneMain, peerWrite(0x03, "x")); err == nil || errors.Is(err, ErrBackoff) {
		t.Fatalf("a call to a port nobody listens on: %v, want the dial failure", err)
	}
	if _, err := a.net.Call(patient, "b", transport.ChannelData, LaneMain, peerWrite(0x03, "x")); !errors.Is(err, ErrBackoff) {
		t.Fatalf("the call after a failed dial: %v, want ErrBackoff", err)
	}
}

// TestAPeerSilentForSilentAfterStillStartsTheBackoff: the excuse is for a caller in a hurry. A
// peer that was given SilentAfter or longer and said nothing is one that does not answer, and the
// calls behind it must fail at once, as they did, instead of each waiting out its own deadline.
func TestAPeerSilentForSilentAfterStillStartsTheBackoff(t *testing.T) {
	idA, idB := peerTestIdentity(t), peerTestIdentity(t)
	addrs := map[string]string{}
	lookup := func(id string) (string, bool) { addr, ok := addrs[id]; return addr, ok }
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	a := peerTestNode(t, "a", idA, []string{idB.fp}, lookup, func(cfg *Config) { cfg.SilentAfter = 20 * time.Millisecond })
	b := peerTestNode(t, "b", idB, []string{idA.fp}, lookup, func(cfg *Config) {
		cfg.Data = func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			if string(req.Body) == "slow" {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return &transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: req.Env.Kind}, Body: req.Body}, nil
		}
	})
	addrs["a"], addrs["b"] = a.addr, b.addr
	if _, err := a.net.Call(peerCtx(t), "b", transport.ChannelData, LaneMain, peerWrite(0x03, "first")); err != nil {
		t.Fatalf("the first call, which opens the connection: %v", err)
	}
	patient := deadlineFirstCtx{Context: context.Background(), deadline: time.Now().Add(60 * time.Millisecond)}
	if _, err := a.net.Call(patient, "b", transport.ChannelData, LaneMain, peerWrite(0x03, "slow")); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a call whose peer says nothing for 60 ms: %v, want the socket's deadline error", err)
	}
	if _, err := a.net.Call(peerCtx(t), "b", transport.ChannelData, LaneMain, peerWrite(0x03, "next")); !errors.Is(err, ErrBackoff) {
		t.Fatalf("the call after a peer stayed silent for three times SilentAfter: %v, want ErrBackoff", err)
	}
}

// TestADialThatEndsOnItsCallersDeadlineDoesNotPutThePeerInBackoff is BUG-1141. A Tick's catch-up
// workers start calls on the catch-up lane until the advance budget ends, and a call that needs a
// new connection on a loaded host dials after that deadline has passed while the context's timer
// has not run yet. The dial fails at once with "i/o timeout", which net reports as
// context.DeadlineExceeded, not the socket's os.ErrDeadlineExceeded, so Call read the caller's
// own deadline as the peer failing: hundreds of such dials a minute kept a healthy previous
// owner's catch-up lane in backoff, every catch-up to it was refused without being sent, and the
// restarted owner's returned pairs stayed held far past the bound.
// [BREAK: in callerDeadlinePassed, match os.ErrDeadlineExceeded alone]
func TestADialThatEndsOnItsCallersDeadlineDoesNotPutThePeerInBackoff(t *testing.T) {
	idA, idB := peerTestIdentity(t), peerTestIdentity(t)
	addrs := map[string]string{}
	lookup := func(id string) (string, bool) { addr, ok := addrs[id]; return addr, ok }
	a := peerTestNode(t, "a", idA, []string{idB.fp}, lookup, nil)
	b := peerTestNode(t, "b", idB, []string{idA.fp}, lookup, func(cfg *Config) {
		cfg.Data = func(_ context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			return &transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: req.Env.Kind}, Body: req.Body}, nil
		}
	})
	addrs["a"], addrs["b"] = a.addr, b.addr

	late := deadlineFirstCtx{Context: context.Background(), deadline: time.Now().Add(-time.Millisecond)}
	for range 3 {
		_, err := a.net.Call(late, "b", transport.ChannelData, LaneCatchUp, peerWrite(0x03, "late"))
		if err == nil || errors.Is(err, ErrBackoff) {
			t.Fatalf("a call whose deadline passed before it dialed: %v, want the dial's deadline error and no backoff", err)
		}
	}
	reply, err := a.net.Call(peerCtx(t), "b", transport.ChannelData, LaneCatchUp, peerWrite(0x03, "next"))
	if err != nil || string(reply.Body) != "next" {
		t.Fatalf("the call after dials that ended on their caller's deadline: %v. b was never given time to answer, so its lane must not be in backoff", err)
	}
}

// TestADialDeadlineErrorBeforeItsCallersDeadlineStillStartsTheBackoff: the BUG-1141 excuse for a
// dial's context.DeadlineExceeded holds only once the caller's own deadline has passed. A dial
// that reports a deadline while the caller still has a minute left ran out of a deadline of its
// own, which is the peer's failure.
// [BREAK: in callerDeadlinePassed, excuse context.DeadlineExceeded whatever the caller's deadline]
func TestADialDeadlineErrorBeforeItsCallersDeadlineStillStartsTheBackoff(t *testing.T) {
	idA := peerTestIdentity(t)
	a := peerTestNode(t, "a", idA, nil, func(string) (string, bool) { return "127.0.0.1:1", true }, func(cfg *Config) {
		cfg.Dial = func(context.Context, string, transport.Channel, string) (net.Conn, error) {
			return nil, context.DeadlineExceeded
		}
	})
	patient := deadlineFirstCtx{Context: context.Background(), deadline: time.Now().Add(time.Minute)}
	if _, err := a.net.Call(patient, "b", transport.ChannelData, LaneCatchUp, peerWrite(0x03, "x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a call whose dial reports a deadline: %v, want context.DeadlineExceeded", err)
	}
	if _, err := a.net.Call(patient, "b", transport.ChannelData, LaneCatchUp, peerWrite(0x03, "x")); !errors.Is(err, ErrBackoff) {
		t.Fatalf("the call after a dial failed with a minute of the caller's deadline left: %v, want ErrBackoff", err)
	}
}
