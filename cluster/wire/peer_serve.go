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

// catchUpReadBound is how long this node reads its log for req. The owner serving one of its
// copies reads for catchUpServeTimeout, which the copy waits for (BUG-0993). Every other request
// keeps linkCallTimeout: the handoff's, which the old owner serves to the new one inside a 250 ms
// budget, and a seed's closing round, so neither leaves a long read behind for nobody.
//
// A copy serving another copy's catch-up (the source is the copy with the highest position, not
// always the owner) keeps linkCallTimeout too, by decision (BUG-1008). CATCHUP_REQ carries nothing
// that tells such a request from the handoff's catch-up of a new owner that is already a committed
// copy, which this node serves before the commit under the 250 ms budget; a 10 s read for that
// requester would run for nobody, and telling them apart needs a field on the wire. A slow
// copy-to-copy serve fails with an error frame, which the queue counts as the source answering
// (it is not gated), and the pair retries at its own backoff; the owner serves the long read.
func (n *Node) catchUpReadBound(req CatchUpRequest) time.Duration {
	if owner, ok := n.ownerOf(req.Slot, req.DB); !ok || owner != n.cfg.NodeID {
		return linkCallTimeout
	}
	if n.cl.seed != nil && n.cl.seed.Holds(req.Slot, req.DB, req.Node) {
		return linkCallTimeout
	}
	return catchUpServeTimeout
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
	// the log is made durable through them before the position is reported to a peer (spec 3.4). The
	// asker treats the error as silence and keeps its hold.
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
	if err == nil && (answer.Held || answer.Forward) {
		err = &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf("the forwarded write to slot %d was not ordered on %s because %s. Nothing was written. Retry it in a few seconds: a retry with the same request id is safe", env.Slot, n.cfg.NodeID, answer.notOrderedBecause())}
	}
	if err == nil && answer.ApplyFailure != nil {
		// The reply codec has no field for the failure, and the ordered result is nil after one: sent as
		// an answer, the forwarding node would report applied, with an empty document for a Return. The
		// refusal form carries the code and words, and a retry with the same request id is deduped.
		database, _ := n.topology.DatabaseName(env.DBID)
		err = &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"the forwarded write to slot %d of database %q is durable at %s on %s but applying it failed, so it has no result. Retry it with the same request id to read its answer once the pair has recovered",
			env.Slot, database, answer.Pos, n.cfg.NodeID)}
	}
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(transport.KindForwardWriteReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	return n.reply(transport.KindForwardWriteReply, env, EncodeForwardWriteAnswer(answer)), nil
}

func (n *Node) serveForwardRead(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	msg, err := DecodeForwardReadBody(body)
	if err != nil {
		return nil, err
	}
	msg.Req.Slot, msg.Req.DBID, msg.Req.FromNode, msg.Req.FrameEpoch = env.Slot, env.DBID, true, env.Epoch
	if refusal := n.refusedUntilApplied(ctx, env, "read"); refusal != nil {
		return n.reply(transport.KindForwardReadReply, env, EncodeForwardRefusal(refusal)), nil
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

// serveStoredRead answers the declaration read of conventions 20: one seek, no position,
// and only of the _buckets bucket.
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
	if n.reader == nil {
		return nil
	}
	if row, ok := n.topology.Database(db); ok {
		if owner, held := n.topology.Table().Owner(slot, row.RF); held && owner.ID == n.cfg.NodeID {
			n.own.Acquire(slot, db)
		}
	}
	cause := n.reader.cfg.Gate.MissCause(slot, db)
	if cause == "" {
		return nil
	}
	database, _ := n.topology.DatabaseName(db)
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"%s cannot yet say whether a bucket document exists in slot %d of database %q: %s. Nothing was done. Retry in a few seconds; a retry with the same request id is safe, and 'nodes' shows whether every member is active",
		n.cfg.NodeID, slot, database, cause)}
}

// awaitMissHold parks a DDL statement's declaration read on the hold of its own pair, bounded by
// the budget a parked write has (the caller's deadline, or defaultHeldWriteBudget), and reports
// whether the hold ended before then. A read that was not released, or whose hold the Handoff does
// not own, gets false and keeps the UNAVAILABLE of missRefusal (BUG-1062).
func (n *Node) awaitMissHold(ctx context.Context, slot uint16, db uint64) bool {
	if n.handoff == nil {
		return false
	}
	release, err := n.handoff.Hold(ctx, HeldRequest{Slot: slot, DB: db, Read: true, Deadline: defaultHeldWriteBudget})
	// A release to another node means this node stopped owning the slot: its own store's miss
	// proves nothing about a bucket the new owner may hold, so the refusal stands.
	return err == nil && release.Local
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
