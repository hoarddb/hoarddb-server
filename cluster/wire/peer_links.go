package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// peerLinks is the real Link, handoff link, read forwarder and write forwarder of a
// networked node: each method is one request and one reply on a peer's data channel.
// Replication and handoff use the main lane; a catch-up request uses the catch-up lane, so it
// and replication never queue behind each other (BUG-0991); a forwarded client request uses the
// forward lane, so a long catch-up never queues a client write behind it.
type peerLinks struct {
	self  string
	net   *peer.Network
	hello func() transport.Handshake
	decl  func(db, bucket uint64) (machine.Declaration, bool)
	// version is the committed cluster version; a nil version is a build below every feature.
	version func() uint8
	// onAck hands a WRITE_ACK that arrived as a reply to the replicator.
	onAck func(WriteAck)
}

var (
	_ Link           = (*peerLinks)(nil)
	_ AckBatcher     = (*peerLinks)(nil)
	_ WriteBatcher   = (*peerLinks)(nil)
	_ HandoffLink    = (*peerLinks)(nil)
	_ ReadForwarder  = (*peerLinks)(nil)
	_ WriteForwarder = (*peerLinks)(nil)
)

// WriteForwarder sends a write this node may not order to the owner it names.
type WriteForwarder interface {
	// ForwardWrite sends req, whose Hop is already counted, to owner and returns its answer
	// or its refusal.
	ForwardWrite(ctx context.Context, owner string, req WriteRequest) (WriteAnswer, error)
	// ForwardRewrite sends req, which carries a RewriteSpec and whose Hop is already counted, to
	// owner, which builds the rewrite from the spec and runs it. It returns what a local write
	// with that rewrite returns: the answer, the owner's refusal tagged with the outcome the
	// owner knows, or the sentinel the rewrite's guard returned there. An alter's built-on
	// version is handed to the spec's OnBuilt.
	ForwardRewrite(ctx context.Context, owner string, req WriteRequest) (WriteAnswer, error)
}

func (l *peerLinks) envelope(kind byte, epoch uint64, slot uint16, db uint64) transport.Envelope {
	return transport.Envelope{Version: transport.EnvelopeVersion, Kind: kind, Epoch: epoch, StateSeq: l.hello().StateSeq, Slot: slot, DBID: db}
}

// linkCallTimeout bounds one replication, catch-up, handoff or declaration-read call, so a
// peer that is stopped with its sockets open costs one timeout and not the replicator's
// whole pass, and a declaration read that waits in vain reports itself in 2 s. A forwarded
// client request keeps the client's own deadline; a rewrite forwarded from the sweep loop, which
// has none, is bounded by this too (WriteRequest.ForwardBound, set by DropBucket.finishSwept).
const linkCallTimeout = 2 * time.Second

// catchUpServeTimeout bounds the log read an owner does for one CATCHUP_REQ of one of its copies,
// and catchUpCallTimeout the copy's wait for its answer: the read plus a link bound, so an owner
// whose read ran out sends that answer before the copy stops waiting. A served catch-up reads the
// log back from the pair's tail (BUG-0980), and on an owner whose cache is cold after a restart and
// whose disk is busy with its own ship walks one chunk can take longer than linkCallTimeout; with
// that bound it failed every time, and the copy stayed behind for hours (BUG-0993). The catch-up
// lane has connections of its own (BUG-0991), so a long call holds no replication.
const (
	catchUpServeTimeout = 10 * time.Second
	catchUpCallTimeout  = catchUpServeTimeout + linkCallTimeout
)

func (l *peerLinks) call(ctx context.Context, target string, lane peer.Lane, env transport.Envelope, body []byte, wantKind byte) (*transport.Message, error) {
	return l.callOn(ctx, transport.ChannelData, target, lane, env, body, wantKind)
}

// callOn is call on channel ch: the data channel for replication and handoff, the seed
// channel for a pull.
func (l *peerLinks) callOn(ctx context.Context, ch transport.Channel, target string, lane peer.Lane, env transport.Envelope, body []byte, wantKind byte) (*transport.Message, error) {
	// Only the data channel's replication, handoff, catch-up and declaration-read calls are
	// bounded here. A seed call has its own bound (dialSeed): the register's 2 s, the stream's
	// seed_idle_seconds.
	if ch == transport.ChannelData {
		bound := time.Duration(0)
		switch lane {
		case peer.LaneMain, peer.LaneDecl:
			bound = linkCallTimeout
		case peer.LaneCatchUp:
			bound = catchUpCallTimeout
		}
		if bound > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, bound)
			defer cancel()
		}
	}
	reply, err := l.net.Call(ctx, target, ch, lane, transport.Message{Env: env, Body: body})
	if err != nil {
		return nil, err
	}
	if wantKind == 0 {
		return reply, nil
	}
	if reply == nil || reply.Env.Kind != wantKind {
		got := byte(0)
		if reply != nil {
			got = reply.Env.Kind
		}
		return nil, fmt.Errorf("%s answered kind 0x%02x with kind 0x%02x, want 0x%02x", target, env.Kind, got, wantKind)
	}
	return reply, nil
}

// Write implements Link: the WRITE goes out and returns once the copy has answered. The
// answer is a receipt (the copy queued the frame) or, when the copy did not queue it, a
// WRITE_ACK that goes to the replicator. A receipt is not an acknowledgement: the durable
// WRITE_ACK arrives later on the copy's own call (Ack on the copy, case 0x02 here).
func (l *peerLinks) Write(ctx context.Context, target string, frame WriteFrame) error {
	reply, err := l.call(ctx, target, peer.LaneMain, l.envelope(0x01, frame.Epoch, frame.Slot, frame.DB), EncodeWriteBody(frame.PairRecord), 0)
	if err != nil {
		return fmt.Errorf("sending WRITE for slot %d to %s: %w", frame.Slot, target, err)
	}
	return l.readWriteReply(target, frame, reply)
}

// Ack implements Link.
func (l *peerLinks) Ack(ctx context.Context, target string, ack WriteAck) error {
	if _, err := l.call(ctx, target, peer.LaneMain, l.envelope(0x02, l.hello().Epoch, ack.Slot, ack.DB), EncodeWriteAckBody(ack), 0); err != nil {
		return fmt.Errorf("sending WRITE_ACK for slot %d to %s: %w", ack.Slot, target, err)
	}
	return nil
}

// AckBatch implements AckBatcher: one WRITE_ACK_BATCH call carries the acks of every pair in acks. The envelope carries this
// node's epoch and slot and database 0, because each entry names its own pair; the owner reads the sender from the handshake.
func (l *peerLinks) AckBatch(ctx context.Context, target string, acks []WriteAck) error {
	body, err := EncodeWriteAckBatchBody(acks)
	if err != nil {
		return fmt.Errorf("encoding a WRITE_ACK_BATCH of %d acks for %s: %w", len(acks), target, err)
	}
	if _, err := l.call(ctx, target, peer.LaneMain, l.envelope(transport.KindWriteAckBatch, l.hello().Epoch, 0, 0), body, 0); err != nil {
		return fmt.Errorf("sending WRITE_ACK_BATCH of %d acks to %s: %w", len(acks), target, err)
	}
	return nil
}

// WriteBatch implements WriteBatcher: one WRITE_BATCH call carries the records of every frame, which all share frames[0]'s epoch. The
// envelope names no slot or database because each entry names its own pair; the owner is the handshake's sender. The reply must be
// the empty receipt: a copy answers an entry it did not queue on the ack path, never in this reply.
func (l *peerLinks) WriteBatch(ctx context.Context, target string, frames []WriteFrame) error {
	entries := make([]WriteEntry, 0, len(frames))
	for _, frame := range frames {
		entries = append(entries, WriteEntry{Slot: frame.Slot, DB: frame.DB, PairRecord: frame.PairRecord})
	}
	body, err := EncodeWriteBatchBody(entries)
	if err != nil {
		return fmt.Errorf("encoding a WRITE_BATCH of %d WRITEs for %s: %w", len(frames), target, err)
	}
	reply, err := l.call(ctx, target, peer.LaneMain, l.envelope(transport.KindWriteBatch, frames[0].Epoch, 0, 0), body, 0)
	if err != nil {
		return fmt.Errorf("sending %d WRITEs to %s: %w", len(frames), target, err)
	}
	if reply != nil {
		return fmt.Errorf("%s answered a WRITE_BATCH with kind 0x%02x, want an empty receipt", target, reply.Env.Kind)
	}
	return nil
}

// CatchUp implements Link.
func (l *peerLinks) CatchUp(ctx context.Context, source string, req CatchUpRequest) (CatchUpChunk, error) {
	reply, err := l.call(ctx, source, peer.LaneCatchUp, l.envelope(0x03, req.Epoch, req.Slot, req.DB), EncodeCatchUpReqBody(req), 0x04)
	if err != nil {
		return CatchUpChunk{}, fmt.Errorf("asking %s for a catch-up of slot %d: %w", source, req.Slot, err)
	}
	return DecodeCatchUpChunkBody(reply.Body)
}

// SendHandoffReq implements HandoffLink.
func (l *peerLinks) SendHandoffReq(ctx context.Context, target string, db uint64, msg HandoffReq) error {
	body, err := EncodeHandoffReq(msg)
	if err != nil {
		return err
	}
	_, err = l.call(ctx, target, peer.LaneMain, l.envelope(kindHandoffReq, msg.ToEpoch, 0, db), body, 0)
	return err
}

// SendHandoffStopped implements HandoffLink.
func (l *peerLinks) SendHandoffStopped(ctx context.Context, target string, db uint64, msg HandoffStopped) error {
	body, err := EncodeHandoffStopped(msg)
	if err != nil {
		return err
	}
	_, err = l.call(ctx, target, peer.LaneMain, l.envelope(transport.KindHandoffStopped, msg.ToEpoch, 0, db), body, 0)
	return err
}

// SendHandoffReady implements HandoffLink.
func (l *peerLinks) SendHandoffReady(ctx context.Context, target string, db uint64, msg HandoffReady) error {
	body, err := EncodeHandoffReady(msg)
	if err != nil {
		return err
	}
	_, err = l.call(ctx, target, peer.LaneMain, l.envelope(kindHandoffReady, msg.ToEpoch, 0, db), body, 0)
	return err
}

// QueryPosition implements HandoffLink.
func (l *peerLinks) QueryPosition(ctx context.Context, target string, query PositionQuery) (PositionReply, error) {
	body, err := EncodePositionQuery(query)
	if err != nil {
		return PositionReply{}, err
	}
	reply, err := l.call(ctx, target, peer.LaneMain, l.envelope(kindPositionQuery, l.hello().Epoch, query.Slot, query.DB), body, kindPositionReply)
	if err != nil {
		return PositionReply{}, fmt.Errorf("asking %s for the position of slot %d: %w", target, query.Slot, err)
	}
	return DecodePositionReply(reply.Body)
}

// unreachableForward is the error a forwarded request returns when the owner could not be
// reached: the coded UNAVAILABLE a client reads, with the transport failure kept in the chain
// so errors.Is still sees peer.ErrBackoff and the dial error.
type unreachableForward struct {
	coded *cluster.Error
	cause error
}

func (e *unreachableForward) Error() string { return e.coded.Message }

// Unwrap lets errors.As find the coded error and errors.Is find the transport cause.
func (e *unreachableForward) Unwrap() []error { return []error{e.coded, e.cause} }

// unreachableOwner gives a transport failure of a forward the coded UNAVAILABLE text of cond.
// A failure the caller caused (its own context ended) and a refusal that already carries a
// code pass through unchanged: the first is not the owner's fault and the second already
// says what to do. A body over the peer bound is not the owner's fault either: the write is
// refused for its size (the ring entry refuses such a document first, BUG-0946), and blaming
// the owner would teach the client to retry a size it can never send.
func unreachableOwner(ctx context.Context, cond cluster.Condition, owner string, cause error) error {
	var coded *cluster.Error
	if errors.As(cause, &coded) {
		return cause
	}
	if ctx.Err() != nil {
		// The caller's own deadline passing is still a refusal the client must read with a code;
		// only a caller that cancelled is gone and gets its own cancellation back.
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return cause
		}
		timedOut := cluster.CondForwardReadTimedOut
		if cond == cluster.CondForwardWriteUnreachable {
			timedOut = cluster.CondForwardWriteTimedOut
		}
		return &unreachableForward{
			coded: &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(timedOut, map[string]string{"owner": owner})},
			cause: cause,
		}
	}
	if errors.Is(cause, peer.ErrTooLarge) {
		return &unreachableForward{coded: messageTooLarge().(*cluster.Error), cause: cause}
	}
	return &unreachableForward{
		coded: &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cond, map[string]string{"owner": owner})},
		cause: cause,
	}
}

// ForwardRead implements ReadForwarder.
func (l *peerLinks) ForwardRead(ctx context.Context, owner string, req ReadRequest) (Document, error) {
	body, err := EncodeForwardReadBody(ForwardReadBody{Req: req})
	if err != nil {
		return Document{}, err
	}
	reply, err := l.call(ctx, owner, peer.LaneForward, l.envelope(transport.KindForwardRead, l.hello().Epoch, req.Slot, req.DBID), body, transport.KindForwardReadReply)
	if err != nil {
		return Document{}, unreachableOwner(ctx, cluster.CondForwardReadUnreachable, owner, fmt.Errorf("forwarding the read of %s to %s: %w", req.idText(), owner, err))
	}
	doc, err := DecodeForwardReadDocument(reply.Body)
	if err != nil {
		return Document{}, clientFacing(err, owner)
	}
	if decl, ok := l.decl(req.DBID, req.BucketID); ok {
		doc.Decl = decl
	}
	return doc, nil
}

// ForwardWrite implements WriteForwarder.
func (l *peerLinks) ForwardWrite(ctx context.Context, owner string, req WriteRequest) (WriteAnswer, error) {
	body, err := EncodeForwardWriteBody(req)
	if err != nil {
		return WriteAnswer{}, err
	}
	reply, err := l.call(ctx, owner, peer.LaneForward, l.envelope(transport.KindForwardWrite, l.hello().Epoch, req.Slot, req.DBID), body, transport.KindForwardWriteReply)
	if err != nil {
		return WriteAnswer{}, brokenForward(ctx, owner, fmt.Errorf("forwarding the write to %s: %w", owner, err))
	}
	answer, err := DecodeForwardWriteReply(reply.Body)
	return answer, clientFacing(err, owner)
}

// brokenForward is the error of a forwarded write whose owner was not heard from: the connection
// broke or the call ran out of time. The owner may have applied the write first, so the outcome
// is unknown, and the server never sends such a write again: the caller repeats the statement.
func brokenForward(ctx context.Context, owner string, cause error) error {
	return unknownOutcome(unreachableOwner(ctx, cluster.CondForwardWriteUnreachable, owner, cause))
}

// ForwardRewrite implements WriteForwarder.
func (l *peerLinks) ForwardRewrite(ctx context.Context, owner string, req WriteRequest) (WriteAnswer, error) {
	body, err := EncodeForwardRewriteBody(req)
	if err != nil {
		return WriteAnswer{}, notApplied(err)
	}
	reply, err := l.call(ctx, owner, peer.LaneForward, l.envelope(transport.KindForwardRewrite, l.hello().Epoch, req.Slot, req.DBID), body, transport.KindForwardRewriteReply)
	if err != nil {
		return WriteAnswer{}, brokenForward(ctx, owner, fmt.Errorf("forwarding the declaration rewrite to %s: %w", owner, err))
	}
	answer, builtOn, err := DecodeForwardRewriteReply(reply.Body, req.RewriteSpec.Kind)
	if err != nil {
		return WriteAnswer{}, clientFacing(err, owner)
	}
	if req.RewriteSpec.OnBuilt != nil {
		req.RewriteSpec.OnBuilt(builtOn)
	}
	return answer, nil
}

// DumpPin sends one DUMP_PIN to member on the forward lane, as FORWARD_REWRITE is sent, and returns
// its answer; a member's refusal comes back in DumpPinReply.Refusal, and the error is for a call
// that did not complete. The envelope carries the sender's committed epoch, slot and database 0.
func (l *peerLinks) DumpPin(ctx context.Context, member string, req DumpPinRequest) (DumpPinReply, error) {
	body, err := EncodeDumpPin(req)
	if err != nil {
		return DumpPinReply{}, fmt.Errorf("encoding DUMP_PIN for %s: %w", member, err)
	}
	reply, err := l.call(ctx, member, peer.LaneForward, l.envelope(transport.KindDumpPin, l.hello().Epoch, 0, 0), body, transport.KindDumpPinReply)
	if err != nil {
		return DumpPinReply{}, fmt.Errorf("sending DUMP_PIN to %s: %w", member, err)
	}
	answer, err := DecodeDumpPinReply(reply.Body)
	if err != nil {
		return DumpPinReply{}, fmt.Errorf("reading the DUMP_PIN_REPLY of %s: %w", member, err)
	}
	return answer, nil
}

// readStored asks owner for the stored fields of one document of the _buckets bucket.
func (l *peerLinks) readStored(ctx context.Context, owner string, read DeclarationRead) (map[uint16][]byte, bool, error) {
	body, err := EncodeForwardReadBody(ForwardReadBody{Stored: true, Req: ReadRequest{BucketID: store.BucketsBucketID, EncID: read.EncodedID}})
	if err != nil {
		return nil, false, err
	}
	reply, err := l.call(ctx, owner, peer.LaneDecl, l.envelope(transport.KindForwardRead, l.hello().Epoch, read.Slot, read.DBID), body, transport.KindForwardReadReply)
	if err != nil {
		return nil, false, fmt.Errorf("reading a declaration at %s: %w", owner, err)
	}
	return DecodeForwardReadStored(reply.Body)
}

// vouchable reports whether the cluster carries the vouched declaration read, so a member sends
// sub-kind 4 only to peers that decode it.
func (l *peerLinks) vouchable() bool {
	return l.version != nil && cluster.RequireFeature(l.version(), cluster.FeatureVouchedDeclarationRead) == nil
}

// readVouched asks owner for the stored fields of one declaration and the version it vouches for,
// where asked is the version the caller needs the owner to have published. Below the feature's level it
// sends the plain stored read and returns machine.NoVouch, because an older owner would refuse sub-kind 4.
func (l *peerLinks) readVouched(ctx context.Context, owner string, read DeclarationRead, asked int64) (stored map[uint16][]byte, found bool, vouched int64, err error) {
	if !l.vouchable() {
		stored, found, err = l.readStored(ctx, owner, read)
		return stored, found, machine.NoVouch, err
	}
	body, err := EncodeForwardReadBody(ForwardReadBody{Vouched: true, Asked: asked, Req: ReadRequest{BucketID: store.BucketsBucketID, EncID: read.EncodedID}})
	if err != nil {
		return nil, false, 0, fmt.Errorf("encoding the vouched read of a declaration for %s: %w", owner, err)
	}
	reply, err := l.call(ctx, owner, peer.LaneDecl, l.envelope(transport.KindForwardRead, l.hello().Epoch, read.Slot, read.DBID), body, transport.KindForwardReadReply)
	if err != nil {
		return nil, false, 0, fmt.Errorf("reading a declaration at %s: %w", owner, err)
	}
	return DecodeForwardReadVouched(reply.Body)
}

// networkDeclarations reads a declaration from the node that owns its slot: this node's
// own Badger when that is itself, the owner's data channel otherwise.
type networkDeclarations struct {
	self  string
	local *LocalDeclarationReader
	links *peerLinks
	// miss refuses a miss of the local store while this node's pair is not proven current
	// (Node.missRefusal); nil is always final.
	miss func(slot uint16, db uint64) *cluster.Error
	// missInSection is miss for a read made under a pair's lock (DeclarationRead.InPairSection): it
	// takes neither the Handoff's lock nor a pair's (Node.missRefusalInSection). Nil uses miss.
	missInSection func(slot uint16, db uint64) *cluster.Error
	// wait parks on the hold of this node's own pair and returns nil when it ended here (Node.awaitMissHold);
	// nil never waits. Only a read with WaitOnHold uses it (BUG-1062).
	wait func(ctx context.Context, slot uint16, db uint64) error
	// warn logs a refusal this reader hands to its caller (Node.warnMissRefused); nil logs nothing.
	warn func(slot uint16, db uint64, refusal *cluster.Error)
}

// refused is the refusal a read finally returns, logged once.
func (r networkDeclarations) refused(slot uint16, db uint64, refusal *cluster.Error) *cluster.Error {
	if r.warn != nil {
		r.warn(slot, db, refusal)
	}
	return refusal
}

// missOf is the refusal of a miss of the local store for read, nil when the miss is final.
func (r networkDeclarations) missOf(read DeclarationRead) *cluster.Error {
	if read.InPairSection && r.missInSection != nil {
		return r.missInSection(read.Slot, read.DBID)
	}
	return r.miss(read.Slot, read.DBID)
}

var _ DeclarationReader = networkDeclarations{}
var _ reverseStateReader = networkDeclarations{}

// ReadDeclaration implements DeclarationReader.
func (r networkDeclarations) ReadDeclaration(ctx context.Context, owner cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	if owner.ID != r.self {
		return r.links.readStored(ctx, owner.ID, read)
	}
	stored, found, err := r.local.ReadDeclaration(ctx, owner, read)
	if err != nil || found || r.miss == nil {
		return stored, found, err
	}
	refusal := r.missOf(read)
	if refusal == nil {
		return stored, found, nil
	}
	found, err = r.settleMiss(ctx, read, refusal, func() (bool, error) {
		var again error
		stored, found, again = r.local.ReadDeclaration(ctx, owner, read)
		return found, again
	})
	return stored, found, err
}

var _ VouchedDeclarationReader = networkDeclarations{}

// ReadVouched implements VouchedDeclarationReader: a remote owner through the vouched frame, this
// node's own store through the same read the owner's frame handler runs. A miss of the local store
// is refused or waited out exactly as ReadDeclaration does, but only once the owner has caught up with
// asked: the at-once answer below it is not a miss.
func (r networkDeclarations) ReadVouched(ctx context.Context, owner cluster.Member, read DeclarationRead, asked int64) (VouchedRead, error) {
	if owner.ID != r.self {
		stored, found, vouched, err := r.links.readVouched(ctx, owner.ID, read, asked)
		return VouchedRead{Stored: stored, Found: found, Vouched: vouched}, err
	}
	answer, err := r.local.ReadVouched(ctx, owner, read, asked)
	behind := answer.Vouched != machine.NoVouch && answer.Vouched < asked
	if err != nil || answer.Found || behind || r.miss == nil {
		return answer, err
	}
	refusal := r.missOf(read)
	if refusal == nil {
		return answer, nil
	}
	answer.Found, err = r.settleMiss(ctx, read, refusal, func() (bool, error) {
		var again error
		answer, again = r.local.ReadVouched(ctx, owner, read, asked)
		return answer.Found, again
	})
	return answer, err
}

// missPoll is how often a read whose hold keeps reopening looks again; the hold has no signal to
// park on between a release and the next opening.
const missPoll = 5 * time.Millisecond

// endsWithAHold says a refusal's cause is a hold the Handoff ends, so waiting on it again is
// worth the budget. Boot replay, the undecided window (the latter is waited out by
// awaitMissHold itself) and a pair waiting for a down member (text A: the Handoff refuses it
// at once, and its pair stays closed for that member) are refused at once when they survive a
// release.
func endsWithAHold(refusal *cluster.Error) bool {
	return strings.Contains(refusal.Message, restartHoldCause) || strings.Contains(refusal.Message, handoffHoldCause)
}

// settleMiss turns a refused miss of this node's own store into the final answer of a DDL read
// (BUG-1062, BUG-1063): while the miss is refused and the budget (defaultHeldWriteBudget, or the
// caller's context) remains, it waits on the hold and reads again, polling at missPoll so a hold that
// reopens between a release and the re-check cannot spin. found and err are those of reread; a
// refusal that outlives the budget is returned as the error, with the hold's error wrapped in when
// the wait itself failed.
func (r networkDeclarations) settleMiss(ctx context.Context, read DeclarationRead, refusal *cluster.Error, reread func() (bool, error)) (bool, error) {
	budget := time.NewTimer(defaultHeldWriteBudget)
	defer budget.Stop()
	for first := true; ; first = false {
		if !read.WaitOnHold || r.wait == nil || (!first && !endsWithAHold(refusal)) {
			return false, r.refused(read.Slot, read.DBID, refusal)
		}
		if waitErr := r.wait(ctx, read.Slot, read.DBID); waitErr != nil {
			refusal = r.refused(read.Slot, read.DBID, refusal)
			if errors.Is(waitErr, errMissHoldNotLocal) {
				return false, refusal
			}
			return false, fmt.Errorf("%w (the wait for it failed: %v)", refusal, waitErr)
		}
		if found, err := reread(); err != nil || found {
			return found, err
		}
		if refusal = r.missOf(read); refusal == nil {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, r.refused(read.Slot, read.DBID, refusal)
		case <-budget.C:
			return false, r.refused(read.Slot, read.DBID, refusal)
		case <-time.After(missPoll):
		}
	}
}

// ReadBucketName implements DeclarationReader.
func (r networkDeclarations) ReadBucketName(ctx context.Context, owner cluster.Member, read DeclarationRead) (string, bool, error) {
	if owner.ID == r.self {
		name, found, err := r.local.ReadBucketName(ctx, owner, read)
		if err == nil && !found && r.miss != nil {
			if refusal := r.missOf(read); refusal != nil {
				found, err = r.settleMiss(ctx, read, refusal, func() (bool, error) {
					var again error
					name, found, again = r.local.ReadBucketName(ctx, owner, read)
					return found, again
				})
			}
		}
		return name, found, err
	}
	stored, found, err := r.links.readStored(ctx, owner.ID, read)
	if err != nil || !found {
		return "", false, err
	}
	name, err := storedString(stored[createFieldName])
	if err != nil {
		return "", false, fmt.Errorf("reading the name of the reverse-index document %x: %w", read.EncodedID, err)
	}
	return name, true, nil
}

// ReadReverseState implements reverseStateReader: the state word of the reverse-index document of
// read, from this node's own store when it owns the slot and the owner's data channel otherwise,
// as ReadBucketName reads the same document.
func (r networkDeclarations) ReadReverseState(ctx context.Context, owner cluster.Member, read DeclarationRead) (string, bool, error) {
	if owner.ID == r.self {
		state, found, err := r.local.ReadReverseState(ctx, owner, read)
		if err == nil && !found && r.miss != nil {
			if refusal := r.missOf(read); refusal != nil {
				found, err = r.settleMiss(ctx, read, refusal, func() (bool, error) {
					var again error
					state, found, again = r.local.ReadReverseState(ctx, owner, read)
					return found, again
				})
			}
		}
		return state, found, err
	}
	stored, found, err := r.links.readStored(ctx, owner.ID, read)
	if err != nil || !found {
		return "", false, err
	}
	state, err := storedString(stored[createFieldState])
	if err != nil {
		return "", false, fmt.Errorf("reading the state of the reverse-index document %x: %w", read.EncodedID, err)
	}
	return state, true, nil
}

// ScanCount sends one SLOT_COUNT to owner for the slots of req.Mask and returns its count. The
// epoch rides in the envelope. A refusal the owner sent comes back as its *cluster.Error, a build
// that does not serve the kind as an UNAVAILABLE naming it, an error the owner raised while it scanned
// as an UNAVAILABLE quoting it, and anything else (no answer, a closed
// connection) as the transport error, which the coordinator reports as the owner not answering.
func (l *peerLinks) ScanCount(ctx context.Context, owner string, req cluster.SlotCountRequest) (int64, error) {
	body, err := EncodeSlotCount(SlotCountRequest{DBID: req.DBID, BucketID: req.BucketID, Filter: req.Filter, Mask: req.Mask[:]})
	if err != nil {
		return 0, err
	}
	reply, err := l.call(ctx, owner, peer.LaneCount, l.envelope(KindSlotCount, req.Epoch, 0, req.DBID), body, KindSlotCountReply)
	if err != nil {
		if refused := slotCountNotServed(owner, err); refused != nil {
			return 0, refused
		}
		var refusal *transport.WireError
		if errors.As(err, &refusal) {
			// The owner answered, with an error of its own (a storage failure while it scanned): it
			// is up, so it is not reported as down, and its words are kept.
			return 0, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"%s answered the count with an error: %s. Nothing was returned. Look at the log of %s for the cause, then run the count again", owner, strings.TrimSuffix(refusal.Message, "."), owner)}
		}
		return 0, fmt.Errorf("asking %s to count its slots: %w", owner, err)
	}
	count, err := decodeSlotCountAnswer(reply.Body)
	return count, clientFacing(err, owner)
}

// ScanList sends one SLOT_LIST to owner for the slots of req.Mask and returns its page. The error
// forms are those of ScanCount.
func (l *peerLinks) ScanList(ctx context.Context, owner string, req cluster.SlotListRequest) (cluster.SlotListReply, error) {
	body, err := EncodeSlotList(SlotListRequest{
		DBID: req.DBID, BucketID: req.BucketID, Filter: req.Filter, Mask: req.Mask[:],
		ResumeSlot: req.ResumeSlot, ResumeID: req.ResumeID, Want: int32(req.Want), MaxBytes: req.MaxBytes, Fields: req.Fields,
		Snapshot: req.Snapshot,
	})
	if err != nil {
		return cluster.SlotListReply{}, err
	}
	reply, err := l.call(ctx, owner, peer.LaneCount, l.envelope(KindSlotList, req.Epoch, 0, req.DBID), body, KindSlotListReply)
	if err != nil {
		if refused := slotListNotServed(owner, err); refused != nil {
			return cluster.SlotListReply{}, refused
		}
		var refusal *transport.WireError
		if errors.As(err, &refusal) {
			return cluster.SlotListReply{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"%s answered the listing with an error: %s. Nothing was returned. Look at the log of %s for the cause, then run the command again", owner, strings.TrimSuffix(refusal.Message, "."), owner)}
		}
		return cluster.SlotListReply{}, fmt.Errorf("asking %s to list its slots: %w", owner, err)
	}
	page, err := decodeSlotListAnswer(reply.Body)
	return page, clientFacing(err, owner)
}

// QueryPositions implements HandoffLink: one POSITION_BATCH_QUERY for the slots of database db.
func (l *peerLinks) QueryPositions(ctx context.Context, target string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	return l.QueryPositionsOn(ctx, target, peer.LaneMain, db, slots)
}

// QueryPositionsOn is QueryPositions on a named lane. The armed log cut asks on peer.LaneLogCut; callOn gives
// that lane no bound of its own, so the caller's context must carry the deadline.
func (l *peerLinks) QueryPositionsOn(ctx context.Context, target string, lane peer.Lane, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	body, err := EncodePositionBatchQuery(PositionBatchQuery{Bitmap: BitmapOfSlots(slots)})
	if err != nil {
		return nil, err
	}
	reply, err := l.call(ctx, target, lane, l.envelope(kindPositionBatchQuery, l.hello().Epoch, 0, db), body, kindPositionBatchReply)
	if err != nil {
		return nil, fmt.Errorf("asking %s for the positions of %d slots of database %d: %w", target, len(slots), db, err)
	}
	return DecodePositionBatchReply(reply.Body)
}
