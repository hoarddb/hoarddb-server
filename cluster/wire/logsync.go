package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// LOG_SYNC (buffered-durability spec 4): sync_database and an alter to durable ask every member to make
// its log durable through everything it has appended, and return when all have. The log is shared by every
// database of a node, so a member fsyncs once however many databases are buffered.
//
// Rule 11: no state per bucket or per database. A call is O(members), a member's work is one fsync.

// logSyncTimeout bounds the wait for one member, so a member that holds its sockets open and never answers
// is named in R10 instead of the call running into the caller's deadline. A variable so a test of a silent
// member does not wait the real bound, as countOwnerTimeout is.
var logSyncTimeout = 30 * time.Second

// logSyncMaxMessage bounds a refusal message of LOG_SYNC_REPLY.
const logSyncMaxMessage = 16384

const (
	logSyncStatusOK      byte = 0
	logSyncStatusRefused byte = 1
)

// LogSyncReply is a LOG_SYNC_REPLY: the member's synced log sequence once its log is durable, or the
// reason it refused.
type LogSyncReply struct {
	SyncedSeq uint64
	// Refused is non-empty for a REFUSED answer.
	Refused string
}

// EncodeLogSyncReply writes the body of a LOG_SYNC_REPLY.
func EncodeLogSyncReply(reply LogSyncReply) ([]byte, error) {
	if reply.Refused == "" {
		return binary.BigEndian.AppendUint64([]byte{logSyncStatusOK}, reply.SyncedSeq), nil
	}
	if len(reply.Refused) > logSyncMaxMessage {
		return nil, peerRefusal("a LOG_SYNC_REPLY refusal is 1 to %d bytes and this one is %d", logSyncMaxMessage, len(reply.Refused))
	}
	body := binary.BigEndian.AppendUint16([]byte{logSyncStatusRefused}, uint16(len(reply.Refused)))
	return append(body, reply.Refused...), nil
}

// DecodeLogSyncReply reads the body of a LOG_SYNC_REPLY and refuses any other shape.
func DecodeLogSyncReply(body []byte) (LogSyncReply, error) {
	reader := &peerReader{rest: body, what: "LOG_SYNC_REPLY"}
	status, err := reader.u8()
	if err != nil {
		return LogSyncReply{}, err
	}
	switch status {
	case logSyncStatusOK:
		seq, err := reader.u64()
		if err != nil {
			return LogSyncReply{}, err
		}
		return LogSyncReply{SyncedSeq: seq}, reader.done()
	case logSyncStatusRefused:
		length, err := reader.u16()
		if err != nil {
			return LogSyncReply{}, err
		}
		if length == 0 || int(length) > logSyncMaxMessage {
			return LogSyncReply{}, peerRefusal("a LOG_SYNC_REPLY refusal is 1 to %d bytes and this one says %d", logSyncMaxMessage, length)
		}
		message, err := reader.take(int(length))
		if err != nil {
			return LogSyncReply{}, err
		}
		return LogSyncReply{Refused: string(message)}, reader.done()
	}
	return LogSyncReply{}, peerRefusal("a LOG_SYNC_REPLY has status %d, and the statuses are 0 and 1", status)
}

// logFailure is the failure of a member's own log leg: the cause the fsync reported and the last sequence
// the log had confirmed.
type logFailure struct {
	cause string
	after uint64
}

func (f *logFailure) Error() string { return "the log failed an fsync: " + f.cause }

// logSyncCaller asks one other member to make its log durable.
type logSyncCaller interface {
	LogSync(ctx context.Context, member string, db uint64) (LogSyncReply, error)
}

// logSyncPlan is one fan-out: every member of Members, this node (Self) by Local without the wire and the
// others by Peers.
type logSyncPlan struct {
	Database   string
	DatabaseID uint64
	Self       string
	Members    []string
	Local      func(ctx context.Context) error
	Peers      logSyncCaller
}

// runLogSync asks every member in parallel, each bounded by logSyncTimeout, and returns how many confirmed. Any
// member that did not is a refusal: R11 for a failed fsync, R10 for everything else. The first failure in
// member order is the one reported, so a repeat names the same node.
func runLogSync(ctx context.Context, plan logSyncPlan) (int, error) {
	members := slices.Clone(plan.Members)
	slices.Sort(members)
	failures := make([]error, len(members))
	var wg sync.WaitGroup
	for i, member := range members {
		wg.Add(1)
		go func() {
			defer wg.Done()
			legCtx, cancel := context.WithTimeout(ctx, logSyncTimeout)
			defer cancel()
			failures[i] = plan.syncOne(legCtx, member)
		}()
	}
	wg.Wait()
	for i, failure := range failures {
		if failure != nil {
			return 0, plan.refusal(members[i], failure, ctx.Err() != nil)
		}
	}
	return len(members), nil
}

// syncOne is one member's leg. It returns nil only for a confirmation.
func (p logSyncPlan) syncOne(ctx context.Context, member string) error {
	if member == p.Self {
		return p.Local(ctx)
	}
	reply, err := p.Peers.LogSync(ctx, member, p.DatabaseID)
	if err != nil {
		return err
	}
	if reply.Refused != "" {
		return &logRefused{message: reply.Refused}
	}
	return nil
}

// logRefused is a member's REFUSED answer.
type logRefused struct{ message string }

func (r *logRefused) Error() string { return r.message }

// refusal words one member's failure. callerGone is true when the caller's own context ended, which is
// reported as that and not as the member's silence.
func (p logSyncPlan) refusal(member string, failure error, callerGone bool) error {
	var local *logFailure
	if errors.As(failure, &local) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.SyncLogFailedRefusal(p.Database, member, cluster.LogFailedText(member, local.cause, local.after))}
	}
	var refused *logRefused
	if errors.As(failure, &refused) {
		if strings.HasPrefix(refused.message, cluster.LogFailedPrefix) {
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.SyncLogFailedRefusal(p.Database, member, refused.message)}
		}
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.SyncUnconfirmedRefusal(p.Database, member, int(logSyncTimeout/time.Second), refused.message)}
	}
	cause := failure.Error()
	if errors.Is(failure, context.DeadlineExceeded) && !callerGone {
		cause = "no answer in time"
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.SyncUnconfirmedRefusal(p.Database, member, int(logSyncTimeout/time.Second), cause)}
}

// LogSync implements logSyncCaller: one LOG_SYNC to member, answered when its log is durable or it refuses.
func (l *peerLinks) LogSync(ctx context.Context, member string, db uint64) (LogSyncReply, error) {
	reply, err := l.call(ctx, member, peer.LaneCount, l.envelope(transport.KindLogSync, 0, 0, db), nil, transport.KindLogSyncReply)
	if err != nil {
		return LogSyncReply{}, err
	}
	return DecodeLogSyncReply(reply.Body)
}

// serveLogSync answers a member's LOG_SYNC. It waits (bounded, as a forwarded frame does) for this node to
// apply the state_seq the sender had applied, so a write the sender acknowledged after a state change this
// node has not seen is not confirmed against an older view; then it makes its log durable through the last
// entry appended and answers with the sequence it confirmed.
func (n *Node) serveLogSync(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	if len(body) != 0 {
		return nil, fmt.Errorf("%w: a LOG_SYNC carries no body and this one carries %d bytes", errPeerBody, len(body))
	}
	if n.awaitSenderState(ctx, env) {
		return n.logSyncAnswer(env, LogSyncReply{Refused: fmt.Sprintf(
			"%s has applied state_seq %d and the node that asked had applied %d, so it did not confirm its log yet", n.cfg.NodeID, n.raft.StateSeq(), env.StateSeq)})
	}
	if err := n.syncOwnLog(); err != nil {
		var failed *logFailure
		if errors.As(err, &failed) {
			return n.logSyncAnswer(env, LogSyncReply{Refused: cluster.LogFailedText(n.cfg.NodeID, failed.cause, failed.after)})
		}
		return nil, err
	}
	return n.logSyncAnswer(env, LogSyncReply{SyncedSeq: n.wal.SyncedSequence()})
}

func (n *Node) logSyncAnswer(env transport.Envelope, reply LogSyncReply) (*transport.Message, error) {
	body, err := EncodeLogSyncReply(reply)
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindLogSyncReply, env, body), nil
}

// syncOwnLog makes this node's log durable through its last appended entry. A log that is closed is the
// node stopping, which is an error of its own; a failed fsync is a *logFailure, reported to the buffered
// window like any other failed flush.
func (n *Node) syncOwnLog() error {
	last := n.wal.LastSequence()
	if last == 0 {
		return nil
	}
	if err := n.logFor().SyncThrough(last); err != nil {
		if errors.Is(err, storage.ErrLogClosed) {
			// The node is stopping: not a failed fsync, so the window is not poisoned and no R14 is logged.
			return fmt.Errorf("%s is stopping and its log is closed", n.cfg.NodeID)
		}
		n.buffered.failed(err)
		return &logFailure{cause: err.Error(), after: n.wal.SyncedSequence()}
	}
	return nil
}

// syncDatabaseLogs makes every write acknowledged to the database durable on every member that is not a
// witness and not removed, and returns how many members confirmed.
func (n *Node) syncDatabaseLogs(ctx context.Context, database string, db uint64) (int, error) {
	state := n.topology.Refresh()
	var members []string
	for _, member := range state.Members {
		if !member.Witness && member.State != cluster.MemberRemoved {
			members = append(members, member.ID)
		}
	}
	plan := logSyncPlan{
		Database: database, DatabaseID: db, Self: n.topology.Self(), Members: members,
		Local: func(context.Context) error { return n.syncOwnLog() },
	}
	if n.cl != nil && n.cl.links != nil {
		plan.Peers = n.cl.links
	} else {
		plan.Peers = noPeerLinks{}
	}
	return runLogSync(ctx, plan)
}

// noPeerLinks answers for a node with no links: it has no other member to ask.
type noPeerLinks struct{}

func (noPeerLinks) LogSync(_ context.Context, member string, _ uint64) (LogSyncReply, error) {
	return LogSyncReply{}, fmt.Errorf("this node has no peer links to ask %s", member)
}
