package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The order and completeness of what an owner delivers to its replicas
// (replication stream build doc, dispatch 3). A frozen peer, a stopped peer and
// a delayed peer are built for real: a peerConn wrapper or a stopped node, never
// a state set by hand.

// streamStatus reports a stream's state and the reason it last left
// streaming.
func (p *peer) streamStatus() (streamState, string) {
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	return p.state, p.stallReason
}

// caughtUp reports whether the stream is streaming, has shipped the log up to
// the boundary it entered streaming at, and the peer has acknowledged
// everything queued for it since.
func (p *peer) caughtUp() bool {
	acked := p.ackedThrough(p.c.self.ID)
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	return p.state == streamStreaming && p.boundaryShipped && acked >= p.queuedThrough
}

// waitForStream wakes p's sender and waits until done holds of its stream, or
// ctx ends. A stalled sender is woken again at every look, as the old direct
// catch-up call tried the peer at once.
func waitForStream(ctx context.Context, p *peer, done func() bool) error {
	for {
		signal := p.c.streamChangedSignal()
		if done() {
			return nil
		}
		if state, _ := p.streamStatus(); state != streamStreaming {
			p.wakeSender()
		}
		select {
		case <-signal:
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			state, reason := p.streamStatus()
			return fmt.Errorf("the stream to %s is %s (%q): %w", p.node.ID, state, reason, ctx.Err())
		}
	}
}

// catchUpPeer is what a test that called the old catch-up directly waits for
// now: the sender has replayed the log to p and p has acknowledged it.
func catchUpPeer(ctx context.Context, p *peer) error {
	return waitForStream(ctx, p, p.caughtUp)
}

// wrapPeerConn makes every connection p uses go through wrap, the live one and
// any it dials later.
func wrapPeerConn(p *peer, wrap func(peerConn) peerConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wrapConn = wrap
	if p.client != nil {
		p.client = wrap(p.client)
	}
}

// heldPushConn holds every replication push sent on it until release is
// closed or the push's context ends — a frozen peer. Everything else passes.
type heldPushConn struct {
	peerConn
	release <-chan struct{}
}

func (h *heldPushConn) SendRequest(ctx context.Context, lane transport.Lane, op transport.Opcode, payload []byte) (*transport.Frame, error) {
	if op == transport.OpReplPush {
		select {
		case <-h.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return h.peerConn.SendRequest(ctx, lane, op, payload)
}

// freezePeer freezes p's replication pushes until the returned function is
// called; the function is safe to call more than once.
func freezePeer(p *peer) (unfreeze func()) {
	release := make(chan struct{})
	wrapPeerConn(p, func(inner peerConn) peerConn { return &heldPushConn{peerConn: inner, release: release} })
	var once sync.Once
	return func() { once.Do(func() { close(release) }) }
}

// listsDatabase reports whether a node's own catalog has the database.
func listsDatabase(t *testing.T, node *testNode, name string) bool {
	t.Helper()
	listed, err := node.server.core.ListDatabases(ListDatabasesRequest{})
	if err != nil {
		t.Fatalf("list databases on %s: %v", node.addr, err)
	}
	for _, database := range listed.Databases {
		if database.Name == name {
			return true
		}
	}
	return false
}
