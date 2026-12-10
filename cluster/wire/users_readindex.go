package wire

import (
	"context"
	"errors"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The read index a login waits for (login spec §17 item 1): before a
// member answers a client-first, it learns the state_seq the cluster's leader had applied after a
// quorum round, which covers every user change the cluster acknowledged; the server then waits
// until this member has installed it. The round is the lease's own (control.Control.ReadIndex on a
// follower, cluster.Raft.ReadIndex on the leader): no second mechanism. A one-voter node has
// nothing to ask. A member that cannot confirm a majority is refused with the NO_QUORUM text that
// refuses its reads and writes.
//
// Rule 11: one internal round trip per login, none per request, nothing per bucket.

// readIndexAttempt bounds one ask, so a leader lost mid-round leaves time to ask the next one
// within the login's bound: a grant meets step_down or is refused. readIndexFlight.run applies it
// to every round, which belongs to no login.
const readIndexAttempt = grantStepDown + 500*time.Millisecond

// readIndexRetry is the pause between two asks of one login: one heartbeat at the defaults, the
// pace at which an election or a lapse becomes visible.
const readIndexRetry = 100 * time.Millisecond

// UsersReadIndex is the state_seq this node must have installed before its user table may answer
// a login. ctx is the login's bound. A refusal carries a *cluster.Error with CodeNoQuorum (joined
// with the cause of the last failed ask, for the log).
func (n *Node) UsersReadIndex(ctx context.Context) (int64, error) { return n.clusterReadIndex(ctx) }

// clusterReadIndex is the state_seq the cluster's leader had applied after a quorum round that
// started after the call: the position a reader must have installed to answer from the cluster's
// current committed state. A node opened without cluster parts has no other table to be behind
// and answers its own position. ctx bounds the wait, and every concurrent caller shares rounds
// through the node's own flight.
func (n *Node) clusterReadIndex(ctx context.Context) (int64, error) {
	if n.cl == nil {
		return n.raft.StateSeq(), nil
	}
	for {
		if n.QuorumLost() {
			return 0, n.noQuorumRefusal(errors.New("no voter majority was confirmed within the quorum bound"))
		}
		seq, err := n.cl.readIndex.share(ctx, n.readIndexOnce)
		if err == nil {
			return seq, nil
		}
		select {
		case <-ctx.Done():
			return 0, n.noQuorumRefusal(err)
		case <-time.After(readIndexRetry):
		}
	}
}

// readIndexOnce is one ask: the leader's own, or a follower's of the leader. ctx is the round's,
// detached from every login; the node's own context still ends it when the node stops.
func (n *Node) readIndexOnce(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(n.cl.ctx, cancel)
	defer stop()
	if n.raft.IsLeader() {
		return n.raft.ReadIndex(ctx)
	}
	seq, err := n.cl.ctrl.ReadIndex(ctx)
	return int64(seq), err
}

// noQuorumRefusal is the NO_QUORUM refusal of reads and writes, as this node words it now.
func (n *Node) noQuorumRefusal(cause error) error {
	args := map[string]string{"v": voterFigure(n.topology), "age": quorumAgeFigure(n.lease)}
	coded := &cluster.Error{Code: cluster.CodeNoQuorum, Message: cluster.CodeNoQuorum.Text(cluster.CondNoQuorum, args)}
	return errors.Join(coded, cause)
}
