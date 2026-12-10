package harness_test

import (
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestARemovedMemberThatStillRunsHoldsNoConnectionAndIsRefusedOnEveryChannel: [a member that stops
// answering while its process and its connections stay (a stalled process, the partition that
// outlasts dead_ms) is removed. Before the removal it holds inbound data and control connections on
// the survivors; after it those are closed, no survivor holds a pooled connection or a control
// client for it, and its new dials on the Raft, data, control and seed channels are refused: at the
// TLS layer, which no longer knows its key, and, with a handshake written, never answered. The
// process is never killed]. BREAK: leave the removal's close of inbound connections out, or the
// removed key believed by the TLS layer.
func TestARemovedMemberThatStillRunsHoldsNoConnectionAndIsRefusedOnEveryChannel(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, "live", 2, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	survivors := slices.DeleteFunc(slices.Clone(c.Running()), func(id string) bool { return id == victim })

	c.Await(victim+" to hold inbound connections on a survivor before the removal", 30*time.Second, func() bool {
		for _, id := range survivors {
			if c.Node(id).InboundConnectionsFrom(victim) > 0 {
				return true
			}
		}
		return false
	})
	c.Stall(victim, true)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("remove-node %s: %v", victim, err)
	}
	if !slices.Contains(c.Running(), victim) {
		t.Fatalf("%s is not running: the test is about a removed process that still runs", victim)
	}
	c.Stall(victim, false)

	for _, id := range survivors {
		c.Await(id+" to hold no connection of any kind to or from the removed "+victim, 15*time.Second, func() bool {
			node := c.Node(id)
			return node.InboundConnectionsFrom(victim) == 0 && node.PooledConnectionsTo(victim) == 0 && !node.ControlClientHeld(victim)
		})
	}

	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	row, _ := memberOf(state, victim)
	target := survivors[0]
	for _, channel := range []transport.Channel{transport.ChannelRaft, transport.ChannelData, transport.ChannelControl, transport.ChannelSeed} {
		conn, err := c.DialChannel(victim, target, channel)
		if err != nil {
			continue // refused at the dial
		}
		hello := transport.Handshake{NodeID: victim, Channel: byte(channel), Incarnation: uint64(row.Incarnation), ClusterID: state.ClusterID, Epoch: uint64(state.Epoch), StateSeq: uint64(state.StateSeq)}
		if encoded, err := hello.Encode(); err == nil {
			_, _ = conn.Write(encoded) // a refused connection may already be closed; the read shows it
		}
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		one := make([]byte, 1)
		n, err := conn.Read(one)
		var timeout net.Error
		if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
			t.Errorf("a new %s connection of the removed %s stayed open or was answered (read %d bytes, %v)", channel, victim, n, err)
		}
		_ = conn.Close()
	}
	for _, id := range survivors {
		if node := c.Node(id); node.PooledConnectionsTo(victim) != 0 || node.ControlClientHeld(victim) {
			t.Errorf("%s holds a connection to the removed %s after its refused dials", id, victim)
		}
	}
}
