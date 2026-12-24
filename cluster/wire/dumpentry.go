package wire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// dumpPinTimeout bounds one member's DUMP_PIN call of a dump_open, dump_keepalive or dump_close
// fan-out, and the close fan-out of a failed open.
const dumpPinTimeout = 10 * time.Second

// dumpPinNoAnswerText is the refusal of an open whose member did not answer.
const dumpPinNoAnswerText = "node %s did not answer the request to open a dump snapshot within %d s, so no snapshot was opened: a dump without %s's part would look complete and be short. Run 'nodes' to see whether %s is up, then run the dump again."

// dumpPinKeepaliveNoAnswerText is the refusal of a keepalive whose member did not answer.
const dumpPinKeepaliveNoAnswerText = "node %s did not answer the request to keep the dump snapshot alive within %d s, so the dump cannot be sure node %s still holds its snapshot. Run 'nodes' to see whether %s is up, then run the dump again."

// dumpDenied is the class-only PERMISSION_DENIED answer for the dump snapshot commands: the
// session holds no reading role on any database, and the request names none.
func dumpDenied() error {
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot use a dump snapshot: the user holds no role that reads on any database. Nothing was done. " +
		"Ask an administrator to run 'grant role reader@* to <user>' if the user should have access"}
}

// dumpDeniedOn is the PERMISSION_DENIED answer for a dump command that named a database
// and the session holds no reading role on it. It names no database, so an existing name the
// session cannot use and a missing one get the same answer.
func dumpDeniedOn() error {
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot use a dump snapshot: the database does not exist on this node, or the user holds no role on it that allows the command. Nothing was done. " +
		"Reading through a dump snapshot needs reader on the database. Ask an administrator to run 'grant role reader@<database> to <user>' if the user should have access"}
}

// ringDumpUser is the authenticated username behind a dump request, or "" when the node runs
// without auth or the session has no identity.
func ringDumpUser(ctx context.Context) string {
	if sess, ok := transport.SessionFromContext(ctx); ok {
		if identity, ok := sess.Identity(); ok {
			return identity.Username
		}
	}
	return ""
}

// DumpOpenResult is what a successful dump_open answers.
type DumpOpenResult struct {
	Snapshot  [16]byte
	Epoch     uint64
	Nodes     int
	ExpiresMs int64
	IdleMs    int32
}

// DumpKeepaliveResult is what a successful dump_keepalive answers.
type DumpKeepaliveResult struct {
	Nodes     int
	ExpiresMs int64
}

// DumpCloseResult is what a successful dump_close answers.
type DumpCloseResult struct {
	Nodes int
}

// DumpOpen opens one dump snapshot session at this entry from the resolved database names it is
// given, draws a random session id and fans DUMP_PIN open out to every ranked data member at e0
// that is not down, self through a direct call. If any member refuses or does not answer, close goes to every
// target, answered or not, and the first refusal in member-id order is returned. Callers resolve an absent
// database list to the names the session can read.
func (n *Node) DumpOpen(ctx context.Context, user string, databases []string) (DumpOpenResult, error) {
	if n.cl == nil || n.cl.dumps == nil {
		return DumpOpenResult{}, dumpSnapshotsUnavailable()
	}
	if len(databases) == 0 {
		return DumpOpenResult{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "dump_open needs at least one resolved database name: resolve an absent database list to the databases the session can read before opening a snapshot. Nothing was opened. Run 'show databases' to list the databases a session can read, or name the databases explicitly"}
	}
	view := n.topology.current()
	e0 := view.epoch
	dbIDs := make([]uint64, 0, len(databases))
	for _, name := range databases {
		id, found := view.byName[name]
		if !found {
			return DumpOpenResult{}, dumpDatabaseNotFound(name)
		}
		dbIDs = append(dbIDs, id)
	}
	slices.Sort(dbIDs)
	dbIDs = slices.Compact(dbIDs)

	id, err := newDumpSnapshotID()
	if err != nil {
		return DumpOpenResult{}, err
	}
	targets := dumpPinTargets(view)
	if len(targets) == 0 {
		return DumpOpenResult{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: "there are no ranked data members to open a dump snapshot on. Nothing was opened. Run 'nodes' to see the cluster, then run the dump again"}
	}
	if !slices.Contains(targets, n.cfg.NodeID) {
		return DumpOpenResult{}, dumpPinEntryRefusal(view, n.cfg.NodeID)
	}
	request := DumpPinRequest{Op: DumpPinOpen, ID: id, Epoch: e0, User: user, DBs: dbIDs}
	results := n.dumpPinFanout(ctx, targets, request)
	var firstErr error
	var minExpires int64
	var minIdle int32
	haveAge := false
	answered := true
	for i, member := range targets {
		result := results[i]
		switch {
		case result.err != nil:
			if firstErr == nil {
				firstErr = dumpPinOpenCallError(member, result.err)
			}
			answered = false
		case result.reply.Refusal != nil:
			if firstErr == nil {
				firstErr = result.reply.Refusal
			}
			answered = false
		case result.reply.Pin != DumpPinHeld:
			if firstErr == nil {
				firstErr = &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
					"node %s answered the request to open a dump snapshot without holding it, so no snapshot was opened. Run the dump again", member)}
			}
			answered = false
		default:
			if !haveAge || result.reply.ExpiresMs < minExpires {
				minExpires = result.reply.ExpiresMs
			}
			if !haveAge || result.reply.IdleMs < minIdle {
				minIdle = result.reply.IdleMs
			}
			haveAge = true
		}
	}
	if firstErr != nil || !answered {
		n.dumpPinCloseEverywhere(ctx, targets, id)
		if firstErr == nil {
			firstErr = &cluster.Error{Code: cluster.CodeUnavailable, Message: "a member did not answer the request to open a dump snapshot, so no snapshot was opened. Run the dump again"}
		}
		return DumpOpenResult{}, firstErr
	}
	return DumpOpenResult{Snapshot: id, Epoch: e0, Nodes: len(targets), ExpiresMs: minExpires, IdleMs: minIdle}, nil
}

// DumpKeepalive touches the dump session at every dumpPinTargets member at the current epoch. The
// entry must hold the pin itself and the session user must be the pin's: without its own pin it
// answers "holds no snapshot" and sends nothing. Any member that reports the pin ended answers
// its reason, first in member-id order.
func (n *Node) DumpKeepalive(ctx context.Context, user string, id [16]byte) (DumpKeepaliveResult, error) {
	if n.cl == nil || n.cl.dumps == nil {
		return DumpKeepaliveResult{}, dumpSnapshotsUnavailable()
	}
	if err := n.cl.dumps.entry(id, user); err != nil {
		return DumpKeepaliveResult{}, err
	}
	view := n.topology.current()
	targets := dumpPinTargets(view)
	if len(targets) == 0 {
		return DumpKeepaliveResult{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: "there are no ranked data members to keep the dump snapshot alive on. Run 'nodes' to see the cluster, then run the dump again"}
	}
	request := DumpPinRequest{Op: DumpPinTouch, ID: id, Epoch: view.epoch}
	results := n.dumpPinFanout(ctx, targets, request)
	var firstErr error
	var minExpires int64
	haveAge := false
	for i, member := range targets {
		result := results[i]
		switch {
		case result.reply.Refusal != nil:
			if firstErr == nil {
				firstErr = result.reply.Refusal
			}
		case result.err != nil:
			if firstErr == nil {
				firstErr = dumpPinKeepaliveCallError(member, result.err)
			}
		case result.reply.Pin != DumpPinHeld:
			if firstErr == nil {
				firstErr = &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
					"node %s answered the request to keep the dump snapshot alive without holding it. Run the dump again", member)}
			}
		default:
			if !haveAge || result.reply.ExpiresMs < minExpires {
				minExpires = result.reply.ExpiresMs
			}
			haveAge = true
		}
	}
	if firstErr != nil {
		return DumpKeepaliveResult{}, firstErr
	}
	return DumpKeepaliveResult{Nodes: len(targets), ExpiresMs: minExpires}, nil
}

// DumpClose closes the dump session at every dumpPinTargets member at the current epoch. The entry
// must hold the pin itself and the session user must be the pin's: without its own pin it answers
// "holds no snapshot" and sends nothing. It counts the pins it closed and never fails for a pin
// that ended on another member or a member it cannot reach; each failed or refused member close is
// logged with its member id and counted, as the failed-open close does. Its close fan-out ignores
// the request's cancellation, as the failed-open close does, so a client that went away cannot
// leave pins behind.
func (n *Node) DumpClose(ctx context.Context, user string, id [16]byte) (DumpCloseResult, error) {
	if n.cl == nil || n.cl.dumps == nil {
		return DumpCloseResult{}, dumpSnapshotsUnavailable()
	}
	if err := n.cl.dumps.entry(id, user); err != nil {
		return DumpCloseResult{}, err
	}
	view := n.topology.current()
	targets := dumpPinTargets(view)
	if len(targets) == 0 {
		return DumpCloseResult{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: "there are no ranked data members to close the dump snapshot on. Run 'nodes' to see the cluster, then run the dump again"}
	}
	request := DumpPinRequest{Op: DumpPinClose, ID: id, Epoch: view.epoch}
	results := n.dumpPinFanout(context.WithoutCancel(ctx), targets, request)
	closed := 0
	failed := 0
	for i, result := range results {
		if dumpPinLogCloseFailure(targets[i], id, result.reply, result.err) {
			failed++
			continue
		}
		if result.reply.Pin == DumpPinClosed {
			closed++
		}
	}
	if failed > 0 {
		dumpPinLogCloseSummary(id, failed, len(targets))
	}
	return DumpCloseResult{Nodes: closed}, nil
}

// dumpPinEntryRefusal is the refusal of dump_open at an entry that is not one of its own targets:
// a witness or an unranked joiner holds no pin, so it could not keep the session alive or close
// it.
func dumpPinEntryRefusal(view *topologyView, self string) *cluster.Error {
	role := "not a ranked data member"
	switch {
	case slices.ContainsFunc(view.witnesses, func(m cluster.Member) bool { return m.ID == self }):
		role = "a witness, which holds no data"
	case view.selfState == cluster.MemberJoining.String():
		role = "a joiner, not yet a ranked data member"
	case view.selfState == cluster.MemberLeaving.String():
		role = "a leaving member, not a ranked data member"
	case view.selfState == cluster.MemberDown.String():
		role = "marked down, so it owns no data until it is active again"
	case view.selfState != "":
		role = view.selfState + ", not a ranked data member"
	}
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"dump_open cannot run on node %s: it is %s. A dump snapshot is held by the ranked data members, and node %s could not keep it alive or close it. Nothing was opened. Send the dump to a data member ('nodes' lists them)",
		self, role, self)}
}

// dumpPinTargets is every ranked data member of view that is not down, in member-id order. A down
// member owns no slot (cluster.SlotTable.Owner), so it serves no pinned read, and waiting for it
// would refuse every dump of a cluster with a dead node. Its return moves the epoch, which ends the
// session's pins before it can own a slot again.
func dumpPinTargets(view *topologyView) []string {
	members := view.table.Members()
	targets := make([]string, 0, len(members))
	for _, member := range members {
		if member.State != cluster.MemberDown {
			targets = append(targets, member.ID)
		}
	}
	return targets
}

// dumpPinCallResult is one target's answer to a DUMP_PIN fan-out.
type dumpPinCallResult struct {
	reply DumpPinReply
	err   error
}

// dumpPinFanout sends request to each target in parallel, one goroutine per target, each bounded
// by dumpPinTimeout and ctx, and returns the results in target order after every goroutine ends.
// A close request retries peer.ErrBackoff within the same bound, as the failed-open close does.
func (n *Node) dumpPinFanout(ctx context.Context, targets []string, request DumpPinRequest) []dumpPinCallResult {
	results := make([]dumpPinCallResult, len(targets))
	var wg sync.WaitGroup
	wg.Add(len(targets))
	for i := range targets {
		go func(index int) {
			defer wg.Done()
			callCtx, cancel := context.WithTimeout(ctx, dumpPinTimeout)
			defer cancel()
			if request.Op == DumpPinClose {
				results[index].reply, results[index].err = n.dumpPinCloseCall(callCtx, targets[index], request)
				return
			}
			results[index].reply, results[index].err = n.dumpPinCall(callCtx, targets[index], request)
		}(i)
	}
	wg.Wait()
	return results
}

// dumpPinBackoffRetry is the pause before retrying a close the peer network refused with
// peer.ErrBackoff: that refusal is local and nothing was sent, and the lane's backoff can have
// been started by the failed open's own timeout.
const dumpPinBackoffRetry = 25 * time.Millisecond

// dumpPinCloseCall sends DUMP_PIN close to member, retrying while the peer network refuses the
// call with peer.ErrBackoff until ctx ends. Close is idempotent, and a local backoff refusal
// sent nothing, so the retry cannot duplicate a close.
func (n *Node) dumpPinCloseCall(ctx context.Context, member string, request DumpPinRequest) (DumpPinReply, error) {
	var reply DumpPinReply
	var err error
	for {
		reply, err = n.dumpPinCall(ctx, member, request)
		if err == nil || !errors.Is(err, peer.ErrBackoff) || ctx.Err() != nil {
			return reply, err
		}
		timer := time.NewTimer(dumpPinBackoffRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return reply, err
		case <-timer.C:
		}
	}
}

// dumpPinLogCloseFailure logs one member's failed or refused close and reports whether it failed.
func dumpPinLogCloseFailure(member string, id [16]byte, reply DumpPinReply, err error) bool {
	switch {
	case err != nil:
		slog.Warn("dump snapshot close failed on a member", "member", member, "id", dumpIDPrefix(id), "error", err)
		return true
	case reply.Refusal != nil:
		slog.Warn("dump snapshot close was refused by a member", "member", member, "id", dumpIDPrefix(id), "code", reply.Refusal.Code, "message", reply.Refusal.Message)
		return true
	}
	return false
}

// dumpPinLogCloseSummary logs the aggregate count of a close fan-out that missed members.
func dumpPinLogCloseSummary(id [16]byte, failed, targets int) {
	slog.Warn("dump snapshot close did not reach every member", "id", dumpIDPrefix(id), "failed", failed, "targets", targets)
}

// dumpPinCloseEverywhere sends close to every target after a failed open, answered or not, and
// waits for every call to finish within its bound. Its close runs on a context that ignores the
// failed open's cancellation, so a client that went away cannot leave pins behind. A close
// refused with peer.ErrBackoff is retried within the same bound, so a backoff left by the
// open's own timeout cannot drop the close. Each close that errors or is refused is counted and
// logged with the member id; a member that did not answer keeps any pin until idle, age or
// epoch ends it.
func (n *Node) dumpPinCloseEverywhere(ctx context.Context, targets []string, id [16]byte) {
	closeCtx := context.WithoutCancel(ctx)
	request := DumpPinRequest{Op: DumpPinClose, ID: id}
	var failed atomic.Int32
	var wg sync.WaitGroup
	wg.Add(len(targets))
	for _, member := range targets {
		go func(member string) {
			defer wg.Done()
			callCtx, cancel := context.WithTimeout(closeCtx, dumpPinTimeout)
			defer cancel()
			reply, err := n.dumpPinCloseCall(callCtx, member, request)
			if dumpPinLogCloseFailure(member, id, reply, err) {
				failed.Add(1)
			}
		}(member)
	}
	wg.Wait()
	if count := failed.Load(); count > 0 {
		dumpPinLogCloseSummary(id, int(count), len(targets))
	}
}

// dumpPinCall sends one DUMP_PIN to member, calling this node's registry directly when member is
// self.
func (n *Node) dumpPinCall(ctx context.Context, member string, request DumpPinRequest) (DumpPinReply, error) {
	if member == n.cfg.NodeID {
		return n.dumpPinLocal(request)
	}
	return n.cl.links.DumpPin(ctx, member, request)
}

// dumpPinLocal runs one DUMP_PIN on this node's registry, as the peer handler does.
func (n *Node) dumpPinLocal(request DumpPinRequest) (DumpPinReply, error) {
	var answer dumpPinAnswer
	var err error
	switch request.Op {
	case DumpPinOpen:
		answer, err = n.cl.dumps.open(request.ID, request.User, request.Epoch, request.DBs)
	case DumpPinTouch:
		answer, err = n.cl.dumps.touch(request.ID)
	default:
		answer = n.cl.dumps.close(request.ID)
	}
	return dumpPinReplyOf(answer, err)
}

func dumpSnapshotID(snapshot []byte) [16]byte {
	var id [16]byte
	copy(id[:], snapshot)
	return id
}

func dumpPinNoAnswer(member string) *cluster.Error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		dumpPinNoAnswerText, member, int(dumpPinTimeout/time.Second), member, member)}
}

// dumpPinOpenCallError words a member's failed open call: the timeout text only when the call
// actually ran out of time, and an unreachable text for an immediate failure.
func dumpPinOpenCallError(member string, err error) *cluster.Error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return dumpPinNoAnswer(member)
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"node %s could not be reached for the request to open a dump snapshot, so no snapshot was opened: a dump without %s's part would look complete and be short. Run 'nodes' to see whether %s is up, then run the dump again.",
		member, member, member)}
}

// dumpPinKeepaliveCallError words a member's failed keepalive call: the timeout text only
// when the call actually ran out of time, and an unreachable text for an immediate
// failure.
func dumpPinKeepaliveCallError(member string, err error) *cluster.Error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			dumpPinKeepaliveNoAnswerText, member, int(dumpPinTimeout/time.Second), member, member)}
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"node %s could not be reached for the request to keep the dump snapshot alive, so the dump cannot be sure node %s still holds its snapshot. Run 'nodes' to see whether %s is up, then run the dump again.",
		member, member, member)}
}

// dumpDatabaseNotFound is the existing database-not-found refusal shared by dump_open's
// named-database check and DumpOpen's own resolution.
func dumpDatabaseNotFound(name string) *cluster.Error {
	return &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
		"database %q not found. Run 'show databases' to list what exists, or 'create database %s' to create it", name, name)}
}

func dumpSnapshotsUnavailable() *cluster.Error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: "dump snapshots are available only on a node that has finished opening its ring cluster. Nothing was done. If this node is still starting, run the command again in a few seconds; if it keeps failing, run 'nodes' to see whether the node is up and restart hoarddb-server"}
}
