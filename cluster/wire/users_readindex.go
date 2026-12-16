package wire

import (
	"context"
	"errors"
	"fmt"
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
	return n.readIndexBy(ctx, n.sharedRound)
}

// errNoVoterMajority is the cause of the NO_QUORUM a read index answers before any round, because the
// node saw no voter majority at that moment. A caller that words other failures differently tells the
// two apart by it and never by reading QuorumLost again, which can have changed since.
var errNoVoterMajority = errors.New("no voter majority was confirmed within the quorum bound")

// sharedRound is one read-index round shared with every caller that waits at the same time
// (readIndexFlight).
func (n *Node) sharedRound(ctx context.Context) (int64, error) {
	return n.cl.readIndex.share(ctx, n.readIndexOnce)
}

// readIndexBy is clusterReadIndex with the way this caller takes a round: sharedRound, or a round with a
// wait of the caller's own before it (pacedRound). Whatever the round, its answer is one read index
// taken after the caller asked.
func (n *Node) readIndexBy(ctx context.Context, round func(context.Context) (int64, error)) (int64, error) {
	if n.cl == nil {
		return n.raft.StateSeq(), nil
	}
	for {
		if n.QuorumLost() {
			return 0, n.noQuorumRefusal(errNoVoterMajority)
		}
		seq, err := round(ctx)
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
	n.cl.readIndexAsks.Add(1)
	if hook := n.cl.opts.BeforeReadIndexAsk; hook != nil {
		hook()
	}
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

// rewriteStateWait bounds how long a declaration rewrite waits for this node to apply the state the
// cluster has committed. The wait absorbs an apply lag of about 100 ms; a node further behind is
// refused and named. A forwarded step's context ends only when the node stops, so the bound is its own.
const rewriteStateWait = 2 * time.Second

// stateWaitPoll is how often the wait looks at the applied state_seq.
const stateWaitPoll = 2 * time.Millisecond

// stateChange names the schema change a rewrite wait guards, for the refusal text.
type stateChange struct {
	// Bucket and Database are what the statement changes.
	Bucket, Database string
	// Statement is the command to run again, as the user types it.
	Statement string
}

// awaitClusterState returns once this node has applied the state_seq a cluster read index named, so a
// rewrite built after it reads a schema version that includes every change already acknowledged. A node
// with no cluster parts has nothing to wait for; a read index refused for want of a majority is returned
// as it is; a node that stops while it waits answers as a stopping node does.
func (n *Node) awaitClusterState(ctx context.Context, change stateChange) error {
	if n.cl == nil {
		return nil
	}
	return awaitApplied(ctx, rewriteStateWait, stateWait{
		readIndex: n.clusterReadIndex,
		applied:   n.raft.StateSeq,
		stopped:   n.cl.ctx.Done(),
		stopping:  n.writer.stoppingRefusal,
		behind: func(applied, index int64) error {
			return stateBehindRefusal(n.cfg.NodeID, applied, index, change)
		},
	})
}

// stateBehindRefusal is the UNAVAILABLE refusal of a node still behind the cluster's committed state when
// the wait ran out. It is tagged not_applied: nothing was written by this attempt.
func stateBehindRefusal(nodeID string, applied, index int64, change stateChange) error {
	return notApplied(refuse(cluster.CodeUnavailable,
		"%s has not applied the cluster's committed schema yet: it is at state_seq %d and the cluster is at %d, so it cannot change the declaration of bucket %q in database %q safely. This attempt wrote nothing and is safe to repeat. Run your '%s' statement again in a moment, or run 'nodes' to see whether %s is still starting or cut off from the others",
		nodeID, applied, index, change.Bucket, change.Database, change.Statement, nodeID))
}

// stateWait is what awaitApplied needs of a node: the cluster's read index, its own applied state_seq, the
// channel that ends when it stops, and the refusals for a node that stopped or is still behind when the
// bound runs out.
type stateWait struct {
	readIndex func(context.Context) (int64, error)
	applied   func() int64
	stopped   <-chan struct{}
	stopping  func() error
	behind    func(applied, index int64) error
}

// awaitApplied asks for the read index once and returns when this node has applied that answer. The
// target is fixed at the first answer: it covers every change acknowledged before the statement began,
// which is all the caller's rewrite needs, and later commits of other buckets never move it (a follower
// one commit behind a steady stream would otherwise never settle). The bound running out is the node
// being behind; the caller giving up is the caller's own error; neither is "no majority", which is the
// read index's refusal when no round ever answered.
func awaitApplied(parent context.Context, bound time.Duration, node stateWait) error {
	ctx, cancel := context.WithTimeout(parent, bound)
	defer cancel()
	var index int64
	ended := func() error {
		switch {
		case parent.Err() != nil:
			return fmt.Errorf("waiting for this node to apply the cluster's state: %w", parent.Err())
		case isClosed(node.stopped):
			return node.stopping()
		}
		return node.behind(node.applied(), index)
	}
	index, err := node.readIndex(ctx)
	if err != nil {
		if parent.Err() != nil || isClosed(node.stopped) {
			return ended()
		}
		return err
	}
	poll := time.NewTicker(stateWaitPoll)
	defer poll.Stop()
	for node.applied() < index {
		select {
		case <-ctx.Done():
			return ended()
		case <-node.stopped:
			return ended()
		case <-poll.C:
		}
	}
	return nil
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// ReadIndexAsks is how many read-index asks this node has made since it opened: one figure per node,
// never per bucket. A test compares it before and after a request to tell whether the request started
// a round (BUG-1186).
func (n *Node) ReadIndexAsks() int64 {
	if n.cl == nil {
		return 0
	}
	return n.cl.readIndexAsks.Load()
}
