package cluster

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
)

// answerAgePair is two Raft transports over loopback stream layers: the sender is the one
// OpenRaft builds (newRaftTransport); the receiver answers every request after delay.
type answerAgePair struct {
	sender     *clampedTransport
	senderLink *streamLayer
	target     hraft.ServerAddress
	dials      atomic.Int64
	delay      atomic.Int64
	// received is signalled once per request the receiver has got, before its delayed answer.
	received chan struct{}
}

// newAnswerAgePair builds the pair; the sender's library config is conf.
func newAnswerAgePair(t *testing.T, conf *hraft.Config) *answerAgePair {
	t.Helper()
	pair := &answerAgePair{}
	receiverLink := answerAgeLink(t, "n2")
	receiver := hraft.NewNetworkTransportWithConfig(&hraft.NetworkTransportConfig{Stream: receiverLink, MaxPool: 2, Timeout: raftApplyTimeout, Logger: hclog.NewNullLogger()})
	stop := make(chan struct{})
	var answering sync.WaitGroup
	answering.Add(1)
	go func() {
		defer answering.Done()
		for {
			select {
			case rpc := <-receiver.Consumer():
				pair.answer(rpc, stop)
			case <-stop:
				return
			}
		}
	}()
	pair.senderLink = answerAgeLink(t, "n1")
	pair.senderLink.dial = func(addr string, timeout time.Duration) (net.Conn, error) {
		pair.dials.Add(1)
		return net.DialTimeout("tcp", addr, timeout)
	}
	conf.Logger = hclog.NewNullLogger()
	pair.sender = newRaftTransport(pair.senderLink, conf)
	pair.target = hraft.ServerAddress(receiverLink.Addr().String())
	t.Cleanup(func() {
		close(stop)
		answering.Wait()
		if err := errors.Join(pair.sender.Close(), receiver.Close()); err != nil {
			t.Errorf("closing the transports: %v", err)
		}
	})
	return pair
}

// answer replies to one request after the pair's delay, reading a snapshot's bytes first.
func (p *answerAgePair) answer(rpc hraft.RPC, stop <-chan struct{}) {
	if p.received != nil {
		select {
		case p.received <- struct{}{}:
		default:
		}
	}
	select {
	case <-time.After(time.Duration(p.delay.Load())):
	case <-stop:
		rpc.Respond(nil, errors.New("the test is over"))
		return
	}
	switch rpc.Command.(type) {
	case *hraft.InstallSnapshotRequest:
		if _, err := io.Copy(io.Discard, rpc.Reader); err != nil {
			rpc.Respond(nil, err)
			return
		}
		rpc.Respond(&hraft.InstallSnapshotResponse{Term: 1, Success: true}, nil)
	default:
		rpc.Respond(&hraft.AppendEntriesResponse{Term: 1, Success: true}, nil)
	}
}

// answerAgeLink is a started stream layer for node id on a loopback listener.
func answerAgeLink(t *testing.T, id string) *streamLayer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	link := newStreamLayer(listener, streamHooks{
		local:                func() localIdentity { return localIdentity{NodeID: id, Range: BuildStateRange()} },
		committedIncarnation: func(string) (uint64, bool) { return 0, false },
	}, RaftLimits{}, hclog.NewNullLogger())
	link.start()
	return link
}

// appendAfter sends one AppendEntries that the receiver answers after delay.
func (p *answerAgePair) appendAfter(delay time.Duration) (time.Duration, error) {
	p.delay.Store(int64(delay))
	var resp hraft.AppendEntriesResponse
	start := time.Now()
	err := p.sender.AppendEntries("n2", p.target, &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}, Term: 1}, &resp)
	return time.Since(start), err
}

// TestARaftAnswerOlderThanTheBoundIsNotCounted: [BUG-1137: an AppendEntries answer that arrives
// more than X, this node's effective HeartbeatTimeout, after the call is returned as an error, so
// the library counts it neither for VerifyLeader nor as the leader's last contact; and
// AppendEntriesPipeline is refused, because a pipelined answer does not pass through
// AppendEntries]. BREAK: remove the age check (the error rows); set MaxRPCsInFlight back to 0 (the
// pipeline assert).
func TestARaftAnswerOlderThanTheBoundIsNotCounted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		heartbeat time.Duration // 0: none set, the library's default of 1 s
		after     time.Duration
		late      bool
	}{
		{"200 ms, answered after 350 ms", 200 * time.Millisecond, 350 * time.Millisecond, true},
		{"300 ms, answered after 450 ms", 300 * time.Millisecond, 450 * time.Millisecond, true},
		{"300 ms, answered after 150 ms", 300 * time.Millisecond, 150 * time.Millisecond, false},
		{"400 ms, answered after 550 ms", 400 * time.Millisecond, 550 * time.Millisecond, true},
		{"400 ms, answered after 350 ms", 400 * time.Millisecond, 350 * time.Millisecond, false},
		{"none set, answered after 1150 ms", 0, 1150 * time.Millisecond, true},
		{"none set, answered after 150 ms", 0, 150 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := hraft.DefaultConfig()
			if tc.heartbeat > 0 {
				conf.HeartbeatTimeout = tc.heartbeat
			}
			pair := newAnswerAgePair(t, conf)
			if _, err := pair.sender.AppendEntriesPipeline("n2", pair.target); !errors.Is(err, hraft.ErrPipelineReplicationNotSupported) {
				t.Errorf("AppendEntriesPipeline answered %v, want ErrPipelineReplicationNotSupported: a pipelined answer is never timed", err)
			}
			took, err := pair.appendAfter(tc.after)
			switch {
			case tc.late && err == nil:
				t.Fatalf("an answer %v after the call was delivered (bound %v): the library would count it", took, conf.HeartbeatTimeout)
			case tc.late:
				for _, want := range []string{string(pair.target), "older than", conf.HeartbeatTimeout.String()} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("the refusal %q does not name %q (the peer, the age and the bound)", err, want)
					}
				}
			case err != nil:
				t.Fatalf("an answer %v after the call, inside the bound %v, was refused: %v", took, conf.HeartbeatTimeout, err)
			}
		})
	}
}

// TestTheRaftAnswerBoundLeavesSnapshotsDialsAndConnectionsAlone: [the answer bound is on
// AppendEntries alone. A snapshot answered late is delivered, a discarded answer leaves its
// connection in the pool, a dial keeps the timeout it was given (the handover's probe needs that)
// and the transport's own I/O timeout stays raftApplyTimeout]. BREAK: pass 300 ms as the
// transport's Timeout (the snapshot row).
func TestTheRaftAnswerBoundLeavesSnapshotsDialsAndConnectionsAlone(t *testing.T) {
	conf := hraft.DefaultConfig()
	conf.HeartbeatTimeout = 300 * time.Millisecond
	if got := raftTransportConfig(nil, conf).Timeout; got != raftApplyTimeout {
		t.Errorf("the transport's I/O timeout is %v, want raftApplyTimeout (%v): snapshots and dials take it", got, raftApplyTimeout)
	}
	pair := newAnswerAgePair(t, conf)
	if _, err := pair.sender.AppendEntriesPipeline("n2", pair.target); !errors.Is(err, hraft.ErrPipelineReplicationNotSupported) {
		t.Errorf("AppendEntriesPipeline answered %v, want ErrPipelineReplicationNotSupported", err)
	}

	t.Run("a snapshot answered after 450 ms is delivered", func(t *testing.T) {
		pair.delay.Store(int64(450 * time.Millisecond))
		var resp hraft.InstallSnapshotResponse
		snapshot := []byte("snapshot bytes")
		err := pair.sender.InstallSnapshot("n2", pair.target, &hraft.InstallSnapshotRequest{
			RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}, Term: 1, Size: int64(len(snapshot)),
		}, &resp, bytes.NewReader(snapshot))
		if err != nil || !resp.Success {
			t.Fatalf("InstallSnapshot answered after 450 ms: %v (success %v), want delivered", err, resp.Success)
		}
	})

	t.Run("a discarded answer leaves its connection in the pool", func(t *testing.T) {
		// Discarded with the bound; the row holds without it too, so it pins the connection alone.
		if _, err := pair.appendAfter(450 * time.Millisecond); err != nil {
			t.Logf("the late answer: %v", err)
		}
		before := pair.dials.Load()
		if _, err := pair.appendAfter(0); err != nil {
			t.Fatalf("the request after a discarded answer: %v", err)
		}
		if dials := pair.dials.Load() - before; dials > 0 {
			t.Errorf("the request after a discarded answer dialled %d more times, want 0: the discarded answer was read whole and its connection pooled", dials)
		}
	})

	t.Run("a dial keeps its timeout", func(t *testing.T) {
		link := answerAgeLink(t, "n3")
		t.Cleanup(func() {
			if err := link.Close(); err != nil {
				t.Errorf("closing the stream layer: %v", err)
			}
		})
		var given atomic.Int64
		link.dial = func(_ string, timeout time.Duration) (net.Conn, error) {
			given.Store(int64(timeout))
			<-time.After(timeout)
			return nil, errors.New("the peer never answered")
		}
		start := time.Now()
		if _, err := link.Dial(pair.target, 50*time.Millisecond); err == nil {
			t.Fatal("a dial to a peer that never answers succeeded")
		}
		if took := time.Since(start); took > 200*time.Millisecond || time.Duration(given.Load()) != 50*time.Millisecond {
			t.Errorf("a dial with a 50 ms timeout took %v and handed the dialer %v, want within 200 ms and 50 ms", took, time.Duration(given.Load()))
		}
	})
}
