package wire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// serveControl answers the control channel: lease requests, probes, failure reports and
// cluster notices.
func (n *Node) serveControl(ctx context.Context, from transport.Handshake, req transport.Message) (*transport.Message, error) {
	if n.cl == nil || !n.cl.serving.Load() {
		return nil, errStarting
	}
	return n.cl.ctrl.Handle(ctx, from, req)
}

// serveData answers the data channel: the replication stream, catch-up, the handoff
// messages, the position query and the two forwards. The sender's id is the handshake's,
// never a field of the message.
func (n *Node) serveData(ctx context.Context, from transport.Handshake, req transport.Message) (*transport.Message, error) {
	if n.cl == nil || !n.cl.serving.Load() {
		return nil, errStarting
	}
	env := req.Env
	switch env.Kind {
	case 0x01:
		return n.serveWrite(from, env, req.Body)
	case 0x02:
		ack, err := DecodeWriteAckBody(req.Body)
		if err != nil {
			return nil, err
		}
		ack.Slot, ack.DB, ack.From = env.Slot, env.DBID, from.NodeID
		if !slices.Contains(n.copiesOf(env.Slot, env.DBID), from.NodeID) {
			return nil, &cluster.Error{Code: cluster.CodeNotOwner, Message: fmt.Sprintf(
				"refused a WRITE_ACK from %s for slot %d: %s is not a copy of that pair at the committed epoch. Nothing was counted", from.NodeID, env.Slot, from.NodeID)}
		}
		n.cl.repl.OnWriteAck(ack)
		return nil, nil
	case transport.KindWriteAckBatch:
		acks, err := DecodeWriteAckBatchBody(req.Body)
		if err != nil {
			return nil, err
		}
		isCopy := func(slot uint16, db uint64, node string) bool { return slices.Contains(n.copiesOf(slot, db), node) }
		return nil, n.cl.repl.OnWriteAckBatch(from.NodeID, acks, isCopy)
	case transport.KindWriteBatch:
		entries, err := DecodeWriteBatchBody(req.Body)
		if err != nil {
			return nil, err
		}
		owns := func(slot uint16, db uint64) bool {
			owner, known := n.ownerOf(slot, db)
			return known && owner == from.NodeID
		}
		n.cl.repl.OnWriteBatch(from.NodeID, env.Epoch, entries, owns)
		return nil, nil
	case 0x03:
		return n.serveCatchUp(ctx, from, env, req.Body)
	case kindHandoffReq:
		msg, err := DecodeHandoffReq(req.Body)
		if err != nil {
			return nil, err
		}
		return nil, n.handoff.OnHandoffReq(from.NodeID, env, msg)
	case transport.KindHandoffStopped:
		msg, err := DecodeHandoffStopped(req.Body)
		if err != nil {
			return nil, err
		}
		return nil, n.handoff.OnHandoffStopped(from.NodeID, env, msg)
	case kindHandoffReady:
		msg, err := DecodeHandoffReady(req.Body)
		if err != nil {
			return nil, err
		}
		return nil, n.handoff.OnHandoffReady(from.NodeID, env, msg)
	case kindPositionQuery:
		return n.servePosition(env, req.Body)
	case kindPositionBatchQuery:
		return n.servePositions(env, req.Body)
	case transport.KindForwardRewrite:
		return n.serveForwardRewrite(ctx, env, req.Body)
	case transport.KindDumpPin:
		return n.serveDumpPin(env, req.Body)
	case transport.KindForwardWrite:
		return n.serveForwardWrite(ctx, env, req.Body)
	case transport.KindForwardRead:
		return n.serveForwardRead(ctx, env, req.Body)
	case KindSlotCount:
		return n.serveSlotCount(ctx, env, req.Body)
	case KindSlotList:
		return n.serveSlotList(ctx, env, req.Body)
	case transport.KindLogSync:
		return n.serveLogSync(ctx, env, req.Body)
	}
	return nil, fmt.Errorf("%w: the data channel of this node does not serve kind 0x%02x", transport.ErrInvalidKind, env.Kind)
}

func (n *Node) reply(kind byte, env transport.Envelope, body []byte) *transport.Message {
	return &transport.Message{Env: transport.Envelope{
		Version: transport.EnvelopeVersion, Kind: kind, Epoch: uint64(n.topology.Committed()), StateSeq: uint64(n.raft.StateSeq()), Slot: env.Slot, DBID: env.DBID,
	}, Body: body}
}

func (n *Node) serveWrite(from transport.Handshake, env transport.Envelope, body []byte) (*transport.Message, error) {
	rec, err := DecodeWriteBody(body)
	if err != nil {
		return nil, err
	}
	if owner, known := n.ownerOf(env.Slot, env.DBID); !known || owner != from.NodeID {
		return nil, &cluster.Error{Code: cluster.CodeNotOwner, Message: fmt.Sprintf(
			"refused a WRITE from %s for slot %d: %s is not the owner of that pair at the committed epoch (the owner is %q). Nothing was applied", from.NodeID, env.Slot, from.NodeID, owner)}
	}
	adm, err := n.cl.repl.AdmitWrite(WriteFrame{Slot: env.Slot, DB: env.DBID, From: from.NodeID, Epoch: env.Epoch, PairRecord: rec})
	if err != nil {
		return nil, err
	}
	ack := adm.ack
	if adm.Admitted() {
		var queued bool
		if ack, queued = n.cl.repl.EnqueueWrite(adm); queued {
			// An empty reply is the receipt. The acknowledgement follows from the apply worker,
			// after the record is fsynced and applied, on the reverse path.
			return nil, nil
		}
	}
	return n.reply(0x02, env, EncodeWriteAckBody(ack)), nil
}

func (n *Node) serveCatchUp(ctx context.Context, from transport.Handshake, env transport.Envelope, body []byte) (*transport.Message, error) {
	req, err := DecodeCatchUpReqBody(body)
	if err != nil {
		return nil, err
	}
	req.Slot, req.DB, req.Node, req.Epoch = env.Slot, env.DBID, from.NodeID, env.Epoch
	if !n.mayCatchUp(env.Slot, env.DBID, from.NodeID) {
		// One text for every caller that is not a copy, so the refusal says nothing about who
		// holds what; a copy racing an epoch change retries on it.
		return nil, &cluster.Error{Code: cluster.CodeEpochFenced, Message: cluster.CodeEpochFenced.Text(cluster.CondEpochFenced, map[string]string{
			"kind": "CATCHUP_REQ", "node": from.NodeID, "e": strconv.FormatUint(env.Epoch, 10), "e_seen": strconv.FormatUint(uint64(n.topology.Committed()), 10),
		})}
	}
	// ctx is the channel server's, which ends when the node stops and not when the caller does
	// (transport.ChannelServer.answer), so the read is bounded by the longest its caller waits: a
	// read still running then is for nobody, and on a long log it used to run to the end while a
	// joiner that gave up every 250 ms kept its sources busy with it (BUG-0980).
	readCtx, cancel := context.WithTimeout(ctx, n.catchUpReadBound(req))
	defer cancel()
	chunk, err := n.answerCatchUp(readCtx, req)
	if err != nil {
		return nil, err
	}
	n.ensureReverseForCatchUp(req.DB, chunk.Records)
	raw, err := EncodeCatchUpChunkBody(chunk)
	if err != nil {
		return nil, err
	}
	return n.reply(0x04, env, raw), nil
}

// catchUpReadBound is how long this node reads its log for req: no longer than the caller waits
// (BUG-0980), and for a copy-queue caller as long as it waits (BUG-0993, BUG-1027). The request's
// kind names the caller, so the bound does not depend on who this node is. The handoff's 250 ms
// budget is a caller deadline; the 2 s of a seed's closing round is not: that call waits up to
// catchUpCallTimeout (peerLinks.callOn, LaneCatchUp), and its 2 s is the pin rule plus a decision
// that a seed's read stays short. A pinned seed round is cut at 2 s either way; an unpinned seed
// drain served by the owner now reads 2 s where it read 10 s, which costs liveness only (a lapsed pin
// restarts the attempt).
//
//  1. A live seed pin held by the requester: linkCallTimeout, whatever the kind (the pinned round).
//  2. Kind copy: catchUpServeTimeout, from the owner or from a copy the source chooser picked.
//  3. Kind short (the handoff's 250 ms budget, a seed's closing round): linkCallTimeout, even on a node
//     that still believes it owns the pair.
//  4. No kind (a sender below cluster version 8): the old rule, catchUpServeTimeout on the owner and
//     linkCallTimeout elsewhere.
func (n *Node) catchUpReadBound(req CatchUpRequest) time.Duration {
	if n.cl.seed != nil && n.cl.seed.Holds(req.Slot, req.DB, req.Node) {
		return linkCallTimeout
	}
	switch req.Kind {
	case CatchUpKindCopy:
		return catchUpServeTimeout
	case CatchUpKindShort:
		return linkCallTimeout
	}
	if owner, ok := n.ownerOf(req.Slot, req.DB); ok && owner == n.cfg.NodeID {
		return catchUpServeTimeout
	}
	return linkCallTimeout
}

// answerCatchUp serves the requester of a live seed pin as the pin's closing round and every
// other copy as a plain catch-up (see Replicator.ServePinnedCatchUp).
func (n *Node) answerCatchUp(ctx context.Context, req CatchUpRequest) (CatchUpChunk, error) {
	if n.cl.seed != nil && n.cl.seed.Holds(req.Slot, req.DB, req.Node) {
		n.cl.seed.touch(req.Slot, req.DB, req.Node)
		return n.cl.repl.ServePinnedCatchUp(ctx, req)
	}
	return n.cl.repl.ServeCatchUp(ctx, req)
}

func (n *Node) servePosition(env transport.Envelope, body []byte) (*transport.Message, error) {
	query, err := DecodePositionQuery(body)
	if err != nil {
		return nil, err
	}
	state, applied, replaying := n.positionAnswer(query.Slot, query.DB)
	if replaying {
		// Before the position is read, and an error, never a state: the pair's log holds
		// acknowledged records above its applied position, and a "not ready" reply would let
		// Handoff.Target account for this copy and open the pair without it.
		return nil, pairReplayingError(n.cfg.NodeID, query.Slot, query.DB)
	}
	// The position was read from applied state, which may hold writes acknowledged before their fsync:
	// the log is made durable through them before the position is reported to a peer. The asker treats
	// the error as silence and keeps its hold.
	if err := n.buffered.barrier(); err != nil {
		return nil, err
	}
	raw, err := EncodePositionReply(PositionReply{Slot: query.Slot, DB: query.DB, State: state, AppliedPos: applied})
	if err != nil {
		return nil, err
	}
	return n.reply(kindPositionReply, env, raw), nil
}

// servePositions answers a POSITION_BATCH_QUERY: one entry per slot the bitmap names, each what
// servePosition answers for it, and state PositionBatchReplaying with no position where
// servePosition refuses (BUG-0973).
func (n *Node) servePositions(env transport.Envelope, body []byte) (*transport.Message, error) {
	query, err := DecodePositionBatchQuery(body)
	if err != nil {
		return nil, err
	}
	slots := SlotsOfBitmap(query.Bitmap)
	if len(slots) == 0 {
		return nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "a POSITION_BATCH_QUERY names no slot: its bitmap is all zeros. The message was dropped; a node that sends this has a bug, so report it with its version"}
	}
	entries := make([]PositionBatchEntry, len(slots))
	for i, slot := range slots {
		entries[i].Slot = slot
		state, applied, replaying := n.positionAnswer(slot, env.DBID)
		if replaying {
			entries[i].State = PositionBatchReplaying
			continue
		}
		entries[i].State, entries[i].AppliedPos = state, applied
	}
	// One barrier covers every position read above (see servePosition).
	if err := n.buffered.barrier(); err != nil {
		return nil, err
	}
	raw, err := EncodePositionBatchReply(entries)
	if err != nil {
		return nil, err
	}
	return n.reply(kindPositionBatchReply, env, raw), nil
}

// positionAnswer is this node's own record of the pair as a position query reads it: its state
// and applied position, or replaying when the pair's boot replay has not finished and it gives no
// position at all.
func (n *Node) positionAnswer(slot uint16, db uint64) (state uint8, applied cluster.Position, replaying bool) {
	if n.pairDeferred(slot, db) {
		return 0, cluster.Position{}, true
	}
	pair := n.pairs.Snapshot(slot, db)
	state = positionState(n.cl.seeding.Load().slotsView().State(slot, db))
	if state == PositionStateReady && (pair.Flags&flagAwaiting != 0 || n.handoff.EvidenceOnly(slot, db)) {
		// This node's own awaiting hold is open, or a further epoch moved the pair away before it
		// ended and the new owner has not sent READY: its record may lack what the copy it waits
		// for ordered, so it is evidence of what it holds (it raises a target, a catch-up may read
		// from it) and never a ready copy that answers for an epoch (BUG-0926).
		state = PositionStateRetired
	}
	return state, pair.AppliedPos, false
}

// forwardCatchUpWait caps how long a forwarded frame about an unknown database waits for this
// node to apply the state_seq its sender had applied. A create database followed at once by a create bucket reaches an owner
// that is a Raft commit behind (tens of milliseconds); two seconds covers that with room, and a
// node that stays behind longer is not worth parking the sender's request for.
const forwardCatchUpWait = 2 * time.Second

// awaitSenderState waits until this node has applied the state_seq the frame's sender had applied,
// and reports true when it is still behind at the end: the cap, the request's context or this
// node's shutdown came first. The common case, no gap, is one read of the applied state_seq.
func (n *Node) awaitSenderState(ctx context.Context, env transport.Envelope) (behind bool) {
	if uint64(n.raft.StateSeq()) >= env.StateSeq {
		return false
	}
	wait := forwardCatchUpWait
	if n.cl.forwardCatchUpCap > 0 {
		wait = n.cl.forwardCatchUpCap
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	poll := time.NewTicker(2 * time.Millisecond)
	defer poll.Stop()
	for uint64(n.raft.StateSeq()) < env.StateSeq {
		select {
		case <-ctx.Done():
			return true
		case <-n.cl.ctx.Done():
			return true
		case <-deadline.C:
			return true
		case <-poll.C:
		}
	}
	return false
}

// notAppliedYet is the refusal for a forwarded frame about a database this node does not know while
// it is still behind its sender: the database is most likely one created a moment ago. The frame
// carries the database's id, not its name (the name is in the row this node has not applied), so the
// text names the id. A ring client sees this text alone: ringRefusalOf keeps the first
// *cluster.Error's message and drops the "creating bucket ... in database ..." wrapper the forwarding
// node adds, so the words must stand without names; a create answers this text with the names
// itself (createb.go:createRun.namedRefusal, BUG-0763 proposed fix 3). The advice is to run the statement again, the only thing a create bucket
// user can do. "Nothing was written" is claimed for this frame only: a create bucket writes its
// reverse index first, so the statement may have partly run, and running it again finishes it.
func (n *Node) notAppliedYet(env transport.Envelope, what string) *cluster.Error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"database %d is not known on %s yet: this node has applied state_seq %d and the node that forwarded the %s had applied %d, so the %s to slot %d was not served, and this frame wrote nothing. The database was most likely created a moment ago: run the statement again in a moment. A statement that may have partly run, such as create bucket, finishes when it is run again",
		env.DBID, n.cfg.NodeID, n.raft.StateSeq(), what, env.StateSeq, what, env.Slot)}
}

// refusedUntilApplied reports the refusal to send when the database the frame is about is unknown
// on this node while the frame's sender is ahead of it and still is after the wait, and nil
// otherwise. Only an unknown database waits: a known one is judged by the owner path at once, so an
// owner that stays behind (a slow apply, a partition that left it a lease) does not park every
// forwarded request of every sender for the cap. A frame for a known database that an epoch move
// has outrun is already fenced by its epoch.
func (n *Node) refusedUntilApplied(ctx context.Context, env transport.Envelope, what string) *cluster.Error {
	if _, known := n.topology.Database(env.DBID); known {
		return nil
	}
	if !n.awaitSenderState(ctx, env) {
		return nil
	}
	if _, known := n.topology.Database(env.DBID); known {
		return nil
	}
	return n.notAppliedYet(env, what)
}

func (n *Node) serveForwardWrite(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	req, err := DecodeForwardWriteBody(body)
	if err != nil {
		return nil, err
	}
	if refusal := n.refusedUntilApplied(ctx, env, "write"); refusal != nil {
		return n.reply(transport.KindForwardWriteReply, env, EncodeForwardRefusal(refusal)), nil
	}
	req.Slot, req.DBID, req.FromNode, req.FrameEpoch = env.Slot, env.DBID, true, env.Epoch
	answer, err := nodeSender{node: n}.Write(ctx, req)
	err = n.forwardedWriteError(env, answer, err)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(transport.KindForwardWriteReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindForwardWriteReply, env, EncodeForwardWriteAnswer(answer)), nil
}

// forwardedWriteError is the error of a forwarded write as its reply carries it: err itself, or
// the refusal that stands for an answer the reply cannot carry (a write that was held or would
// be forwarded again, and one whose apply failed after its append).
func (n *Node) forwardedWriteError(env transport.Envelope, answer WriteAnswer, err error) error {
	if err != nil {
		return err
	}
	if answer.Held || answer.Forward {
		return notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf("the forwarded write to slot %d was not ordered on %s because %s. Nothing was written. Retry it in a few seconds: a retry with the same request id is safe", env.Slot, n.cfg.NodeID, answer.notOrderedBecause())})
	}
	if answer.ApplyFailure != nil {
		// The reply codec has no field for the failure, and the ordered result is nil after one: sent as
		// an answer, the forwarding node would report applied, with an empty document for a Return. The
		// refusal form carries the code and words, and a retry with the same request id is deduped.
		database, _ := n.topology.DatabaseName(env.DBID)
		if answer.Unlogged {
			return notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"the forwarded write to slot %d of database %q failed in the memory store on %s, and a memory database keeps no log of document writes, so it left nothing behind. Nothing was written. Retry it",
				env.Slot, database, n.cfg.NodeID)})
		}
		return outcomeAfterApplyFailure(answer, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"the forwarded write to slot %d of database %q is durable at %s on %s but applying it failed, so it has no result. Retry it with the same request id to read its answer once the pair has recovered",
			env.Slot, database, answer.Pos, n.cfg.NodeID)})
	}
	return nil
}

// serveDumpPin answers DUMP_PIN. A member sends the kind only once cluster version 8 is
// committed, and this node re-checks its own committed version before anything else, refusing in
// the forward refusal form below it. Then it opens, touches or closes its pin of the session.
func (n *Node) serveDumpPin(env transport.Envelope, body []byte) (*transport.Message, error) {
	answer, err := n.answerDumpPin(body)
	reply, err := dumpPinReplyOf(answer, err)
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindDumpPinReply, env, EncodeDumpPinReply(reply)), nil
}

// answerDumpPin checks the committed version before it reads the body, so a node below version 8
// answers every DUMP_PIN with the version refusal, then runs the op. A body that does not decode
// stays the call's error (errPeerBody), as for every other kind.
func (n *Node) answerDumpPin(body []byte) (dumpPinAnswer, error) {
	if err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureDumpSnapshot); err != nil {
		return dumpPinAnswer{}, err
	}
	req, err := DecodeDumpPin(body)
	if err != nil {
		return dumpPinAnswer{}, err
	}
	switch req.Op {
	case DumpPinOpen:
		return n.cl.dumps.open(req.ID, req.User, req.Epoch, req.DBs)
	case DumpPinTouch:
		return n.cl.dumps.touch(req.ID)
	}
	return n.cl.dumps.close(req.ID), nil
}

// serveForwardRewrite runs, as the owner of the key, one step of a drop bucket or an alter bucket
// that another member was asked for (FORWARD_REWRITE). The frame is checked against its spec before
// anything runs; the step's guard is then built from the spec by the same constructor the local
// path uses and handed to the write path, which runs it under the pair's lock. The write is a
// forwarded one in every other respect: its hop is counted, so it is never sent on, and its frame
// epoch is checked.
//
// The guard's context is this handler's, which ends when the node stops and not when the caller
// gives up (as serveCatchUp's). The one peer call a guard makes, the declaration read of the two
// reverse-index steps, is bounded by the declaration lane's own timeout.
//
// The reply says what a local run would have read: the answer and the version an alter built on,
// the guard's verdict (moved, gone), or the refusal with what this owner knows about the write,
// which is the word a client that dialled this member would be given.
func (n *Node) serveForwardRewrite(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	req, err := DecodeForwardRewriteBody(body)
	if err != nil {
		return nil, err
	}
	refused := func(refusal *cluster.Error, cause error) (*transport.Message, error) {
		word, _ := outcomeOf(atWriteBoundary(cause))
		return n.reply(transport.KindForwardRewriteReply, env, EncodeForwardRewriteRefusal(refusal, word)), nil
	}
	if refusal := n.refusedUntilApplied(ctx, env, "write"); refusal != nil {
		return refused(refusal, notApplied(refusal))
	}
	dbName, known := n.topology.DatabaseName(env.DBID)
	if !known {
		refusal := &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
			"database id %d is not in the committed state of %s, so the forwarded step of bucket %q was not run. Nothing was written. Run 'show databases' to list what exists", env.DBID, n.cfg.NodeID, req.RewriteSpec.Name)}
		return refused(refusal, notApplied(refusal))
	}
	if err := checkRewriteFrame(dbName, env.Slot, req); err != nil {
		return nil, err
	}
	var builtOn uint64
	spec := *req.RewriteSpec
	spec.OnBuilt = func(version uint64) { builtOn = version }
	rewrite, err := n.rewriteFor(ctx, env.DBID, spec, req.Op.Fields)
	if err != nil {
		// A refusal of the factory (this node has not applied the cluster's state, or no majority
		// confirmed it) is a reply the asking member can read, not a broken forward.
		var refusal *cluster.Error
		if errors.As(err, &refusal) {
			return refused(refusal, notApplied(refusal))
		}
		return nil, err
	}
	// guardErr is what the guard last returned. The write path wraps it, so it is kept apart to tell
	// a guard's verdict from a refusal of the path itself.
	var guardErr error
	req.Rewrite = func() ([]cluster.FieldOp, error) {
		fields, err := rewrite()
		guardErr = err
		return fields, err
	}
	req.Slot, req.DBID, req.FromNode, req.FrameEpoch, req.Hop = env.Slot, env.DBID, true, env.Epoch, 1
	answer, err := nodeSender{node: n}.Write(ctx, req)
	err = n.forwardedWriteError(env, answer, err)
	if err == nil {
		return n.reply(transport.KindForwardRewriteReply, env, EncodeForwardRewriteAnswer(answer, builtOn)), nil
	}
	if guardErr != nil && errors.Is(err, guardErr) {
		switch {
		case errors.Is(guardErr, errDropGone):
			return n.reply(transport.KindForwardRewriteReply, env, EncodeForwardRewriteVerdict(rewriteVerdictGone)), nil
		case errors.Is(guardErr, errDropMoved), errors.Is(guardErr, errAlterMoved):
			return n.reply(transport.KindForwardRewriteReply, env, EncodeForwardRewriteVerdict(rewriteVerdictMoved)), nil
		}
		var coded *cluster.Error
		if !errors.As(guardErr, &coded) {
			// A guard that could not read what it checks (the declaration's owner is down) ran before
			// any position was taken: the step is refused with its words and nothing was written.
			refusal := &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"%s, which owns slot %d, could not check the step of bucket %q it was sent: %v. Nothing was written. Run the statement again in a moment: it is safe to repeat", n.cfg.NodeID, env.Slot, spec.Name, guardErr)}
			return refused(refusal, notApplied(refusal))
		}
	}
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return refused(refusal, err)
	}
	return nil, err
}

// rewriteFor builds the read-modify-write of spec from this node's own collaborators: a drop's
// steps from the node's DropBucket, the alter's from its AlterBucket.
func (n *Node) rewriteFor(ctx context.Context, dbID uint64, spec RewriteSpec, sent []cluster.FieldOp) (func() ([]cluster.FieldOp, error), error) {
	if spec.Kind == RewriteAlterPending {
		return n.alterer.rewriteFor(ctx, dbID, spec)
	}
	return n.dropper.rewriteFor(ctx, dbID, spec, sent)
}

func (n *Node) serveForwardRead(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	msg, err := DecodeForwardReadBody(body)
	if err != nil {
		return nil, err
	}
	msg.Req.Slot, msg.Req.DBID, msg.Req.FromNode, msg.Req.FrameEpoch = env.Slot, env.DBID, true, env.Epoch
	if refusal := n.refusedPinnedFromMember(msg.Req.Snapshot); refusal != nil {
		return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if refusal := n.refusedUntilApplied(ctx, env, "read"); refusal != nil {
		return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if msg.Vouched {
		return n.serveVouchedRead(ctx, env, msg)
	}
	if msg.Stored {
		return n.serveStoredRead(env, msg.Req)
	}
	if msg.Field != nil {
		return n.serveForwardField(ctx, env, *msg.Field)
	}
	// A peer's read may be the first touch of the pair since a restart: it opens the restart
	// hold like a local one (BUG-0743), or the pair would stay unmarked until a local read.
	n.own.Acquire(env.Slot, env.DBID)
	doc, err := n.reader.Read(ctx, msg.Req)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	raw, err := EncodeForwardReadDocument(doc)
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindForwardReadReply, env, raw), nil
}

// serveStoredRead answers the declaration read: one seek, no position, and only of the
// _buckets bucket.
func (n *Node) serveStoredRead(env transport.Envelope, req ReadRequest) (*transport.Message, error) {
	if req.BucketID != store.BucketsBucketID {
		return nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "a stored read serves the _buckets bucket only. Read other documents with a keyed get"}
	}
	snapshot := n.kv.NewSnapshot()
	defer snapshot.Discard()
	doc, found, err := readStoredDocument(snapshot, req, n.ringAdvice())
	if err != nil {
		return nil, err
	}
	if !found {
		// A bare miss from a pair that is not proven current says nothing about the bucket: the
		// asking node would turn it into PERMISSION_DENIED or NOT_FOUND (BUG-0981). A document
		// that is here is served whatever the fence says (a deferred pair's replay reads
		// declarations this way), so only a miss is refused.
		if refusal := n.missRefusal(env.Slot, env.DBID); refusal != nil {
			n.warnMissRefused(env.Slot, env.DBID, refusal)
			return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
		}
	}
	stored := make(map[uint16][]byte, len(doc.fields))
	for _, field := range doc.fields {
		stored[field.id] = field.stored
	}
	raw, err := EncodeForwardReadStored(stored, found)
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindForwardReadReply, env, raw), nil
}

// serveVouchedRead answers sub-kind 4: the declaration read of serveStoredRead taken under the
// declaration pair's lock at a published version the reply names. Every build that knows the
// sub-kind serves it at any cluster version; only the sender is gated.
func (n *Node) serveVouchedRead(ctx context.Context, env transport.Envelope, msg ForwardReadBody) (*transport.Message, error) {
	if msg.Req.BucketID != store.BucketsBucketID {
		return nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "a stored read serves the _buckets bucket only. Read other documents with a keyed get"}
	}
	reader := NewLocalDeclarationReader(n.kv, n.cfg.NodeID, n.ringAdvice()).WithVouch(n.pairs, n.topology.Published, n.vouchRefusal)
	answer, err := reader.ReadVouched(ctx, cluster.Member{ID: n.cfg.NodeID}, DeclarationRead{DBID: env.DBID, Slot: env.Slot, EncodedID: msg.Req.EncID}, msg.Asked)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	// Below asked the miss is the at-once answer, which says nothing about the bucket.
	if !answer.Found && answer.Vouched >= msg.Asked {
		if refusal := n.missRefusal(env.Slot, env.DBID); refusal != nil {
			n.warnMissRefused(env.Slot, env.DBID, refusal)
			return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
		}
	}
	raw, err := EncodeForwardReadVouched(answer.Stored, answer.Found, answer.Vouched)
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindForwardReadReply, env, raw), nil
}

// warnMissRefused logs the refusal a caller finally receives, once: a DDL read that waits on the
// hold and then succeeds must leave no warning (BUG-1062), so missRefusal itself does not log.
func (n *Node) warnMissRefused(slot uint16, db uint64, refusal *cluster.Error) {
	database, _ := n.topology.DatabaseName(db)
	slog.Warn("a declaration read found no document and this node cannot say it does not exist: answered UNAVAILABLE",
		"owner_node", n.cfg.NodeID, "slot", slot, "database", database, "refusal", refusal.Message)
}

// missRefusal is the UNAVAILABLE a declaration-slot owner answers instead of "no such document"
// while its pair is not proven current, nil when a miss from this node is final. It does not log:
// the caller that hands the refusal on does (warnMissRefused).
func (n *Node) missRefusal(slot uint16, db uint64) *cluster.Error {
	return n.missRefusalFor(slot, db, n.unprovenCause(slot, db))
}

// missRefusalFor words the refusal of a miss whose pair is unproven for cause, nil when cause is "".
func (n *Node) missRefusalFor(slot uint16, db uint64, cause string) *cluster.Error {
	if cause == "" {
		return nil
	}
	database, _ := n.topology.DatabaseName(db)
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"%s cannot yet say whether a bucket document exists in slot %d of database %q: %s. Nothing was done. Retry in a few seconds; a retry with the same request id is safe, and 'nodes' shows whether every member is active",
		n.cfg.NodeID, slot, database, cause)}
}

// missRefusalInSection is missRefusal for a read made under a pair's lock (a one-shot declaration
// read: the boot replay, the apply, check 6a). missRefusal makes the pair's first touch and raises
// its demand, and both take the Handoff's lock, which the Handoff holds while it takes pair locks:
// a HANDOFF_REQ for the pair the caller holds then waited for the caller, the caller for the Handoff,
// and the node stopped answering its peers for good (BUG-1332). So this form reads only what needs
// neither lock, refuses a pair that Acquire has not decided yet, and hands the touch to
// sectionTouches, which makes it outside every pair lock; the caller's retry finds it made.
func (n *Node) missRefusalInSection(slot uint16, db uint64) *cluster.Error {
	if n.reader == nil {
		return nil
	}
	cause := n.reader.cfg.Gate.MissCauseInSection(slot, db)
	if cause == "" && n.ownsSlot(slot, db) && !n.own.acquired(slot, db) {
		cause = "this node has not checked the slot since it started"
	}
	if cause == "" {
		return nil
	}
	n.sectionTouches.add(n, slot, db)
	return n.missRefusalFor(slot, db, cause)
}

// unprovenCause says why this node's pair of slot is not proven current ("" when it is, or when the node
// has no read gate). A first touch of an owned pair opens its restart hold, as a local read does (BUG-0743).
func (n *Node) unprovenCause(slot uint16, db uint64) string {
	if n.reader == nil {
		return ""
	}
	if row, ok := n.topology.Database(db); ok {
		if owner, held := n.topology.Table().Owner(slot, row.RF); held && owner.ID == n.cfg.NodeID {
			n.own.Acquire(slot, db)
		}
	}
	return n.reader.cfg.Gate.MissCause(slot, db)
}

// ownsSlot reports that this node owns slot of database db at its committed epoch.
func (n *Node) ownsSlot(slot uint16, db uint64) bool {
	row, ok := n.topology.Database(db)
	if !ok {
		return false
	}
	owner, held := n.topology.Table().Owner(slot, row.RF)
	return held && owner.ID == n.cfg.NodeID
}

// ownerNotCurrentPhrase is the part of vouchRefusal's text an asker matches (ownerNotCurrent): the
// refusal crosses the wire as a plain UNAVAILABLE, and the asker waits it out like an owner behind its
// version instead of handing it on at once.
const ownerNotCurrentPhrase = "its copy of that slot is not yet current"

// vouchRefusal is the UNAVAILABLE a declaration-slot owner answers a vouched read with while its pair is
// not proven current, nil when it may vouch (BUG-1177). A document found in such a store may lack a table
// the pair's log holds (a failed apply, a deferred boot replay, a restart or handoff not caught up), and
// the asker would cache it as current until the next schema change. It does not log: an asker polls it.
func (n *Node) vouchRefusal(slot uint16, db uint64) *cluster.Error {
	cause := n.unprovenCause(slot, db)
	if cause == "" && !n.ownsSlot(slot, db) {
		// An asker routes by its own committed table: a node that has not applied the epoch making it
		// the owner holds its copy's flags, which say nothing about what the old owner acknowledged; one
		// that has already handed the slot on may lack what the new owner took since.
		cause = fmt.Sprintf("the slot table it has applied (epoch %d) does not name it the slot's owner", n.topology.Committed())
	}
	if cause == "" {
		return nil
	}
	database, _ := n.topology.DatabaseName(db)
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"%s stores the bucket declarations of _buckets slot %d in database %q, but %s: %s, so a declaration read there could miss an acknowledged change. Nothing was read or changed. Send the request again in a few seconds; if it keeps failing, run 'nodes' to see whether every member is active, then 'status' on %s",
		n.cfg.NodeID, slot, database, ownerNotCurrentPhrase, cause, n.cfg.NodeID)}
}

// errMissHoldNotLocal says a hold ended by releasing the pair to another node: this node's own miss
// proves nothing, so the refusal stands and there is no hold error to surface.
var errMissHoldNotLocal = errors.New("the hold was released to another node")

// awaitMissHold parks a DDL statement's declaration read on the hold of its own pair, bounded by
// the budget a parked write has (the caller's deadline, or defaultHeldWriteBudget). It returns nil
// when the hold ended here, errMissHoldNotLocal when it was released to another node, and the
// Handoff's error (budget or context ended, hold not owned) otherwise (BUG-1062).
func (n *Node) awaitMissHold(ctx context.Context, slot uint16, db uint64) error {
	if n.handoff == nil {
		return errMissHoldNotLocal
	}
	// The undecided window after a restart (BUG-0813) opens no barrier, so there is no hold to
	// park on and a miss was refused for the whole of it (BUG-1063). It ends by itself: wait for
	// it within the budget a parked write has, then park on whatever hold it left (none: the hold settles at once).
	if !n.waitOutUndecided(ctx, defaultHeldWriteBudget) {
		return fmt.Errorf("waiting out the restart's undecided window: %w", context.Cause(ctx))
	}
	release, err := n.handoff.Hold(ctx, HeldRequest{Slot: slot, DB: db, Read: true, Deadline: defaultHeldWriteBudget})
	if err != nil {
		return fmt.Errorf("waiting on the hold of slot %d: %w", slot, err)
	}
	// A release to another node means this node stopped owning the slot: its own store's miss
	// proves nothing about a bucket the new owner may hold, so the refusal stands.
	if !release.Local {
		return errMissHoldNotLocal
	}
	return nil
}

// waitOutUndecided waits, for at most budget, until the restart's undecided window is over, and reports
// whether it is. A DDL read and a write that met the window share it (BUG-1063).
func (n *Node) waitOutUndecided(ctx context.Context, budget time.Duration) bool {
	timer := time.NewTimer(budget)
	defer timer.Stop()
	for n.undecided() != "" {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return false
		case <-time.After(undecidedPoll):
		}
	}
	return true
}

// undecidedPoll is how often a waiting DDL read looks at the undecided window; the window has no
// signal of its own to park on.
const undecidedPoll = 5 * time.Millisecond

// undecided is undecidedCause, or the test probe that stands in for it.
func (n *Node) undecided() string {
	if n.undecidedProbe != nil {
		return n.undecidedProbe()
	}
	return n.undecidedCause()
}

// mayCatchUp is the CATCHUP_REQ role check: id must be a copy of the pair at the committed
// epoch or the one before, or the registered receiver of a live seed pin for the pair. The
// replication factor is the database's current one for both.
func (n *Node) mayCatchUp(slot uint16, db uint64, id string) bool {
	info, ok := n.topology.Database(db)
	if !ok {
		return false
	}
	if catchUpEligible(n.topology.Table(), n.handoff.TableBefore(), info.RF, info.RF, slot, id) {
		return true
	}
	// A joining gainer is in no copy set, and the closing round of its seed asks this source
	// for catch-up on the data channel: the registered receiver of a live pin for the pair is
	// served, and nobody else.
	return n.cl != nil && n.cl.seed != nil && n.cl.seed.Holds(slot, db, id)
}
