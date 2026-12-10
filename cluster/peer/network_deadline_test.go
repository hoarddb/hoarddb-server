package peer

import (
	"context"
	"errors"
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
