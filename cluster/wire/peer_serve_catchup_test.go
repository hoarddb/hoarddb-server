package wire

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0763 part 1: a forwarded frame carries the state_seq its sender had applied. A node that
// is behind that state_seq may not know a database the sender already created, and used to refuse
// the forwarded write NOT_FOUND with ids in place of names. serveForwardWrite and serveForwardRead
// now wait, bounded, for the node to catch up, and refuse a still-unknown database with a
// retryable UNAVAILABLE that names it. These tests drive the owner's serve functions with an
// envelope whose state_seq is ahead of the node's, with the wait cap shortened.

const catchUpTestCap = 150 * time.Millisecond

// catchUpFrame is a FORWARD_WRITE frame inserting document id into bucket User of database app, with
// the envelope carrying senderSeq as the sender's applied state_seq.
func catchUpFrame(t *testing.T, node *Node, id string, senderSeq int64) (transport.Envelope, []byte) {
	t.Helper()
	ref, err := node.bucket(context.Background(), u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	docID, fields, err := ref.documentOp(bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: id}})
	if err != nil {
		t.Fatal(err)
	}
	encID, err := store.EncodeComponent(docID)
	if err != nil {
		t.Fatal(err)
	}
	op := ref.template()
	op.Class, op.Fields, op.IDValue, op.EncID = cluster.OpInsert, fields, stringValue(docID), encID
	body, err := EncodeForwardWriteBody(WriteRequest{Op: op, RequestID: [16]byte{0x07, 0x63, 1}, Hop: 1})
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey(u30iDB, "User", encID))
	return transport.Envelope{Slot: slot, DBID: ref.dbID, Epoch: uint64(node.topology.Committed()), StateSeq: uint64(senderSeq)}, body
}

// catchUpStoredRead is a FORWARD_READ frame for the declaration of bucket User, the read a create
// bucket sends first.
func catchUpStoredRead(t *testing.T, node *Node, dbID uint64, senderSeq int64) (transport.Envelope, []byte) {
	t.Helper()
	encID, err := store.EncodeComponent("User")
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey(u30iDB, "_buckets", encID))
	body, err := EncodeForwardReadBody(ForwardReadBody{Stored: true, Req: ReadRequest{BucketID: store.BucketsBucketID, ID: "User", EncID: encID, Hop: 1}})
	if err != nil {
		t.Fatal(err)
	}
	return transport.Envelope{Slot: slot, DBID: dbID, Epoch: uint64(node.topology.Committed()), StateSeq: uint64(senderSeq)}, body
}

// catchUpAdvance commits one more command after delay, moving the node's state_seq by one the way
// the commit a lagging follower is waiting for does.
func catchUpAdvance(t *testing.T, node *Node, delay time.Duration) (done <-chan struct{}) {
	t.Helper()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		time.Sleep(delay)
		if _, err := node.CreateDatabaseRF(context.Background(), "late", 1); err != nil {
			t.Errorf("the commit the forward waits for: %v", err)
		}
	}()
	return finished
}

func catchUpNode(t *testing.T) *Node {
	t.Helper()
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	release := s0HoldPasses(node)
	t.Cleanup(release)
	s0Schema(t, node)
	node.cl.forwardCatchUpCap = catchUpTestCap
	return node
}

func requireNamedUnavailable(t *testing.T, err error, dbID string) {
	t.Helper()
	message := u39Code(t, err, cluster.CodeUnavailable)
	for _, want := range []string{dbID, "run the statement again", "this frame wrote nothing"} {
		if !strings.Contains(message, want) {
			t.Errorf("the refusal %q must contain %q", message, want)
		}
	}
	// A create bucket user holds no request id, and the reverse index is written before the
	// declaration, so the statement is not unchanged.
	for _, banned := range []string{"request id", "Nothing was written or changed"} {
		if strings.Contains(message, banned) {
			t.Errorf("the refusal %q must not contain %q", message, banned)
		}
	}
}

// requireNotTheNotKnownYetRefusal fails when err is the refusal for a database this node had not
// applied yet. After a successful wait the owner path judges the frame and may answer anything
// else, so the tests only pin that this refusal is gone.
func requireNotTheNotKnownYetRefusal(t *testing.T, err error) {
	t.Helper()
	var refusal *cluster.Error
	if errors.As(err, &refusal) && strings.Contains(refusal.Message, "is not known on") {
		t.Fatalf("the frame was refused as not known yet although the commit it waits for arrived: %v", err)
	}
}

// TestAForwardedWriteWaitsForThisNodeToApplyTheSendersState: the frame is about a database the
// sender has created and this node has not applied, one command behind; the write is judged once the
// node has applied it, not refused before. [BREAK: no wait; wait on reads only]
func TestAForwardedWriteWaitsForThisNodeToApplyTheSendersState(t *testing.T) {
	node := catchUpNode(t)
	target := node.raft.StateSeq() + 1
	env, body := catchUpFrame(t, node, "lag-1", target)
	env.DBID = uint64(node.topology.Refresh().NextDatabaseID) // the id the awaited create database takes
	node.cl.forwardCatchUpCap = 30 * time.Second              // the commit arrives well inside it
	finished := catchUpAdvance(t, node, 150*time.Millisecond)
	defer func() { <-finished }()

	reply, err := node.serveForwardWrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite: %v", err)
	}
	if applied := node.raft.StateSeq(); applied < target {
		t.Fatalf("the forwarded write was judged at state_seq %d, before this node applied the sender's %d", applied, target)
	}
	_, refusal := DecodeForwardWriteReply(reply.Body)
	requireNotTheNotKnownYetRefusal(t, refusal)
}

// TestAForwardedWriteForAnUnknownDatabaseIsARetryableRefusalThatNamesItAfterTheCap: the sender is
// at a state this node cannot reach; the database is unknown here. The wait is the cap, and the
// refusal is UNAVAILABLE naming the database. [BREAK: wait without the cap]
func TestAForwardedWriteForAnUnknownDatabaseIsARetryableRefusalThatNamesItAfterTheCap(t *testing.T) {
	node := catchUpNode(t)
	env, body := catchUpFrame(t, node, "lag-2", node.raft.StateSeq()+1000)
	env.DBID = 777777
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	started := time.Now()
	reply, err := node.serveForwardWrite(ctx, env, body)
	waited := time.Since(started)
	if err != nil {
		t.Fatalf("serveForwardWrite returned a transport error instead of a reply: %v", err)
	}
	_, refusal := DecodeForwardWriteReply(reply.Body)
	requireNamedUnavailable(t, refusal, "777777")
	if waited < catchUpTestCap {
		t.Errorf("refused after %v, before the %v cap", waited, catchUpTestCap)
	}
	if waited > 2*time.Second {
		t.Errorf("waited %v: the wait is not bounded by the %v cap", waited, catchUpTestCap)
	}
}

// knownDatabaseServedAtOnce bounds how long a frame for a known database may take with a cap
// of 30 s set: far above any serve, far below the cap, so a wait shows.
const knownDatabaseServedAtOnce = 5 * time.Second

// TestAForwardedWriteForAKnownDatabaseIsServedAtOnceWhenTheSenderIsAhead: a sender ahead on a state
// this node does not reach (a lagging owner) must not park every forwarded write: the database is
// known, so the write is served without waiting. [BREAK: wait before checking the database]
func TestAForwardedWriteForAKnownDatabaseIsServedAtOnceWhenTheSenderIsAhead(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 30 * time.Second
	env, body := catchUpFrame(t, node, "lag-3", node.raft.StateSeq()+1000)
	started := time.Now()
	reply, err := node.serveForwardWrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite: %v", err)
	}
	if waited := time.Since(started); waited > knownDatabaseServedAtOnce {
		t.Errorf("a write to a known database waited %v for the sender's state_seq", waited)
	}
	if _, err := DecodeForwardWriteReply(reply.Body); err != nil {
		t.Fatalf("a write to a known database was refused: %v", err)
	}
}

// TestAForwardedReadForAKnownDatabaseIsServedAtOnceWhenTheSenderIsAhead is the read side.
func TestAForwardedReadForAKnownDatabaseIsServedAtOnceWhenTheSenderIsAhead(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 30 * time.Second
	ref, err := node.bucket(context.Background(), u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	env, body := catchUpStoredRead(t, node, ref.dbID, node.raft.StateSeq()+1000)
	started := time.Now()
	reply, err := node.serveForwardRead(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardRead: %v", err)
	}
	if waited := time.Since(started); waited > knownDatabaseServedAtOnce {
		t.Errorf("a read of a known database waited %v for the sender's state_seq", waited)
	}
	if _, found, err := DecodeForwardReadStored(reply.Body); err != nil || !found {
		t.Fatalf("the declaration read: found %v, err %v", found, err)
	}
}

// TestAForwardedWriteWithNoGapDoesNotWait: the common case is one integer compare.
func TestAForwardedWriteWithNoGapDoesNotWait(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 30 * time.Second
	env, body := catchUpFrame(t, node, "lag-4", node.raft.StateSeq())
	started := time.Now()
	reply, err := node.serveForwardWrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite: %v", err)
	}
	if _, err := DecodeForwardWriteReply(reply.Body); err != nil {
		t.Fatalf("the write was refused: %v", err)
	}
	if waited := time.Since(started); waited > 5*time.Second {
		t.Errorf("a frame with no state_seq gap took %v", waited)
	}
}

// TestAForwardedWriteWaitEndsWithTheRequestContext: a cancelled request does not sit out the cap.
func TestAForwardedWriteWaitEndsWithTheRequestContext(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 30 * time.Second
	env, body := catchUpFrame(t, node, "lag-5", node.raft.StateSeq()+1000)
	env.DBID = 777777
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	reply, err := node.serveForwardWrite(ctx, env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite: %v", err)
	}
	if waited := time.Since(started); waited > 5*time.Second {
		t.Errorf("waited %v after the request context ended", waited)
	}
	_, refusal := DecodeForwardWriteReply(reply.Body)
	requireNamedUnavailable(t, refusal, "777777")
}

// TestAForwardedReadWaitsForThisNodeToApplyTheSendersState is the read side. [BREAK: wait on writes only]
func TestAForwardedReadWaitsForThisNodeToApplyTheSendersState(t *testing.T) {
	node := catchUpNode(t)
	target := node.raft.StateSeq() + 1
	nextDatabase := uint64(node.topology.Refresh().NextDatabaseID) // the id the awaited create database takes
	env, body := catchUpStoredRead(t, node, nextDatabase, target)
	node.cl.forwardCatchUpCap = 30 * time.Second
	finished := catchUpAdvance(t, node, 150*time.Millisecond)
	defer func() { <-finished }()

	reply, err := node.serveForwardRead(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardRead: %v", err)
	}
	if applied := node.raft.StateSeq(); applied < target {
		t.Fatalf("the forwarded read was judged at state_seq %d, before this node applied the sender's %d", applied, target)
	}
	_, _, refusal := DecodeForwardReadStored(reply.Body)
	requireNotTheNotKnownYetRefusal(t, refusal)
}

// TestAForwardedReadForAnUnknownDatabaseIsARetryableRefusalThatNamesItAfterTheCap: the declaration
// read of a create bucket answered "not found" for a database this node had not applied yet.
func TestAForwardedReadForAnUnknownDatabaseIsARetryableRefusalThatNamesItAfterTheCap(t *testing.T) {
	node := catchUpNode(t)
	env, body := catchUpStoredRead(t, node, 777777, node.raft.StateSeq()+1000)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	reply, err := node.serveForwardRead(ctx, env, body)
	waited := time.Since(started)
	if err != nil {
		t.Fatalf("serveForwardRead returned a transport error instead of a reply: %v", err)
	}
	_, _, refusal := DecodeForwardReadStored(reply.Body)
	requireNamedUnavailable(t, refusal, "777777")
	if waited < catchUpTestCap || waited > 2*time.Second {
		t.Errorf("waited %v, want the %v cap", waited, catchUpTestCap)
	}
}

// TestAForwardedWriteWaitEndsWhenThisNodeShutsDown: a node that is closing does not hold a forwarded
// frame for the cap; the wait returns and the refusal names the database. [BREAK: no shutdown branch]
func TestAForwardedWriteWaitEndsWhenThisNodeShutsDown(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 10 * time.Second
	env, body := catchUpFrame(t, node, "lag-6", node.raft.StateSeq()+1000)
	env.DBID = 777777
	time.AfterFunc(100*time.Millisecond, node.cl.cancel)

	started := time.Now()
	reply, err := node.serveForwardWrite(context.Background(), env, body)
	if err != nil {
		t.Fatalf("serveForwardWrite: %v", err)
	}
	if waited := time.Since(started); waited > 5*time.Second {
		t.Errorf("waited %v after this node began shutting down", waited)
	}
	_, refusal := DecodeForwardWriteReply(reply.Body)
	requireNamedUnavailable(t, refusal, "777777")
}

// endlessLog is a log whose read never reaches its end: every batch is one entry of another
// pair, handed over after a pause. It stands for a log long enough that the read outlives its
// caller. Closing stop ends the read with an error.
type endlessLog struct {
	Log
	stop  chan struct{}
	other []byte
	next  uint64
}

var errEndlessLogStopped = errors.New("the endless log was stopped")

func (l *endlessLog) OpenCursor(uint64) (storage.WALCursor, error) { return storage.WALCursor{}, nil }

func (l *endlessLog) SyncedSequence() uint64 { return math.MaxUint64 }

func (l *endlessLog) FirstSequence() (uint64, error) { return 1, nil }

func (l *endlessLog) ReadBatch(cur storage.WALCursor, _ uint64, _ int) ([]storage.WALEntry, storage.WALCursor, error) {
	select {
	case <-l.stop:
		return nil, cur, errEndlessLogStopped
	case <-time.After(5 * time.Millisecond):
	}
	l.next++
	return []storage.WALEntry{{Seq: l.next, Key: l.other}}, cur, nil
}

// TestAnAbandonedCatchUpStopsReadingWithinTheCallTimeout (BUG-0980 part B): the peer channel
// hands every handler the server's lifetime context, so a catch-up whose caller gave up was read
// to the end of the log and its answer thrown away. The handler bounds itself with the longest
// time its caller waits for it: catchUpServeTimeout when the owner serves one of its copies
// (BUG-0993), linkCallTimeout for the handoff's request from the new owner, whose Tick gives up in
// 250 ms. The read ends then, with the deadline as its error.
// [BREAK: serveCatchUp passes the channel's context to the read unbounded]
func TestAnAbandonedCatchUpStopsReadingWithinTheCallTimeout(t *testing.T) {
	for _, tc := range []struct {
		name             string
		owner, requester string
		bound            time.Duration
	}{
		{"the owner serving its copy", "n1", "n2", catchUpServeTimeout},
		{"the old owner serving the handoff", "n2", "n2", linkCallTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCatchUpPinNode(t)
			slot := c.slotOwnedBy(tc.owner, tc.requester, t2DB)
			repl := c.node.cl.repl
			// The source holds records the requester lacks, so the answer needs the log.
			repl.cfg.Pairs.With(slot, t2DB, func(pair *cluster.Pair) { pair.AppliedPos = cluster.Position{Epoch: 3, Seq: 9} })
			stop := make(chan struct{})
			repl.cfg.Log = &endlessLog{Log: repl.cfg.Log, stop: stop, other: storage.PositionKey(slot+1, t2DB, storage.LogPosition(cluster.Position{Epoch: 3, Seq: 1}))}

			// The channel server's context: it ends when the node stops, never when a caller leaves.
			serverCtx := context.WithoutCancel(t.Context())
			env := transport.Envelope{Epoch: 3, Slot: slot, DBID: t2DB}
			body := EncodeCatchUpReqBody(CatchUpRequest{From: cluster.Position{Epoch: 3, Seq: 1}})
			returned := make(chan error, 1)
			started := time.Now()
			go func() {
				_, err := c.node.serveCatchUp(serverCtx, transport.Handshake{NodeID: tc.requester}, env, body)
				returned <- err
			}()
			select {
			case err := <-returned:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("the abandoned catch-up ended with %v, want its own deadline", err)
				}
				if took := time.Since(started); took < tc.bound/2 {
					t.Fatalf("the catch-up was cut after %s, well before the %s its caller may wait for it", took, tc.bound)
				}
			case <-time.After(tc.bound + linkCallTimeout):
				close(stop)
				t.Fatalf("the catch-up was still reading the log %s after it began, with no caller left to answer: want it stopped at %s (it ended with: %v)", tc.bound+linkCallTimeout, tc.bound, <-returned)
			}
			if _, pinned := repl.PinnedFloor(); pinned {
				t.Fatal("the stopped catch-up left its floor pinned")
			}
		})
	}
}

// slotOwnedBy returns a slot of database db that owner owns at the committed epoch and that
// requester may catch up.
func (c *catchUpPinNode) slotOwnedBy(owner, requester string, db uint64) uint16 {
	c.t.Helper()
	for slot := range uint16(8192) { // the table's slots
		if got, ok := c.node.ownerOf(slot, db); ok && got == owner && c.may(requester, slot, db) {
			return slot
		}
	}
	c.t.Fatalf("the fixture is wrong: no slot of database %d is owned by %s and copied by %s", db, owner, requester)
	return 0
}

// TestTheOwnerReadsForItsCopyPastTheLinkBound is BUG-0993: the owner serving one of its copies
// reads its log for longer than the 2 s that bounds a replication call, so a chunk that takes a
// slow owner more than that is still read to its end, not cut by the read's own deadline.
// [BREAK: bound every served catch-up by linkCallTimeout in serveCatchUp]
func TestTheOwnerReadsForItsCopyPastTheLinkBound(t *testing.T) {
	c := newCatchUpPinNode(t)
	slot := c.slotOwnedBy("n1", "n2", t2DB)
	repl := c.node.cl.repl
	// The source holds records the requester lacks, so the answer needs the log, and the log's
	// read ends 1 s after the link bound.
	repl.cfg.Pairs.With(slot, t2DB, func(pair *cluster.Pair) { pair.AppliedPos = cluster.Position{Epoch: 3, Seq: 9} })
	stop := make(chan struct{})
	repl.cfg.Log = &endlessLog{Log: repl.cfg.Log, stop: stop, other: storage.PositionKey(slot+1, t2DB, storage.LogPosition(cluster.Position{Epoch: 3, Seq: 1}))}
	timer := time.AfterFunc(linkCallTimeout+time.Second, func() { close(stop) })
	defer timer.Stop()
	env := transport.Envelope{Epoch: 3, Slot: slot, DBID: t2DB}
	body := EncodeCatchUpReqBody(CatchUpRequest{From: cluster.Position{Epoch: 3, Seq: 1}})
	started := time.Now()
	_, err := c.node.serveCatchUp(context.WithoutCancel(t.Context()), transport.Handshake{NodeID: "n2"}, env, body)
	if !errors.Is(err, errEndlessLogStopped) {
		t.Fatalf("the owner's read for its copy ended after %s with %v, want it read until the log ended at %s", time.Since(started).Round(time.Millisecond), err, linkCallTimeout+time.Second)
	}
}
