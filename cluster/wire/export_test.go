package wire

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// WithGetManyHeld lets an external test (package wire_test) watch the bytes of answers a
// RING_GET_MANY frame holds each time one of its reads lands. It exists in a test file so
// production code carries no such hook.
func WithGetManyHeld(held func(bytes int64)) RingOption {
	return func(s *ringServer) { s.manyHeld = held }
}

// SendStoreVerbForTest writes one store verb with arg to target through the owner write path, as the
// ring server's writeVerb does once the edge has checked the arg. It lets package wire_test send push
// many and put many, which no exported Node method sends yet.
func (n *Node) SendStoreVerbForTest(ctx context.Context, target StoreTarget, verb byte, arg []byte) (WriteAnswer, error) {
	opts, err := newWriteOptions(nil)
	if err != nil {
		return WriteAnswer{}, err
	}
	call, err := n.fieldCall(ctx, target, ringVerbNames[verb])
	if err != nil {
		return WriteAnswer{}, err
	}
	return n.sendVerb(ctx, call, verb, arg, opts)
}

// StoreFieldKeysForTest returns every key of a document's store field in this node's store, keyed by
// what follows the store prefix, and every key of its expiry queue, so two members compare byte for byte.
func (n *Node) StoreFieldKeysForTest(ctx context.Context, target StoreTarget) (fieldKeys, expiryKeys map[string]string, err error) {
	ref, err := n.bucket(ctx, target.Database, target.Bucket)
	if err != nil {
		return nil, nil, err
	}
	fieldID, err := ref.storeField(target.Field)
	if err != nil {
		return nil, nil, err
	}
	encID, err := encodeID(target.ID)
	if err != nil {
		return nil, nil, err
	}
	prefix := store.StorePrefix(ref.slot(encID), ref.dbID, ref.entry.Decl.BucketID, encID, fieldID)
	snapshot := n.kv.NewSnapshot()
	defer snapshot.Discard()
	read := func(lower []byte) (map[string]string, error) {
		keys := map[string]string{}
		it := snapshot.NewIterator(storage.IterOptions{Lower: lower, Upper: keyRangeEnd(lower)})
		defer it.Close()
		for it.Seek(lower); it.Valid(); it.Next() {
			value, err := it.Value()
			if err != nil {
				return nil, err
			}
			keys[string(it.Key()[len(lower):])] = string(value)
		}
		return keys, it.Err()
	}
	if fieldKeys, err = read(prefix); err != nil {
		return nil, nil, err
	}
	expiryKeys, err = read(storage.ExpiryPrefix())
	return fieldKeys, expiryKeys, err
}

// PairReplayNeededForTest reports whether the pair that holds document id is marked for a replay on
// this node: a copy whose apply of a shipped record failed.
func (n *Node) PairReplayNeededForTest(ctx context.Context, db, bucket, id string) (bool, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return false, err
	}
	encID, err := encodeID(id)
	if err != nil {
		return false, err
	}
	return n.pairs.Snapshot(ref.slot(encID), ref.dbID).Flags&flagReplayNeeded != 0, nil
}

// MaxBatchBytesForTest is this node's own batch bound, from its memtable.
func (n *Node) MaxBatchBytesForTest() int64 { return n.kv.MaxBatchBytes() }

// SlotCountCall is one SLOT_COUNT as a test sends it to a node's data channel.
type SlotCountCall struct {
	// From is the sending peer's id; Epoch is the envelope epoch, 0 meaning the node's committed one.
	From  string
	Epoch uint64
	// Database and Bucket name the bucket; Slots are the slots asked for.
	Database, Bucket string
	Slots            []uint16
	Filter           bson.D
}

// ServeSlotCountForTest delivers one SLOT_COUNT (kind 0x10) to this node's data channel, as the
// peer mux would, and returns the reply's kind and body. It lets package wire_test drive the
// handler without a second socket.
func (n *Node) ServeSlotCountForTest(ctx context.Context, call SlotCountCall) (replyKind byte, body []byte, err error) {
	ref, err := n.bucket(ctx, call.Database, call.Bucket)
	if err != nil {
		return 0, nil, err
	}
	raw, err := rawFilter(call.Filter, call.Database, call.Bucket)
	if err != nil {
		return 0, nil, err
	}
	var mask cluster.SlotMask
	for _, slot := range call.Slots {
		mask.Set(slot)
	}
	payload, err := EncodeSlotCount(SlotCountRequest{DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, Filter: raw, Mask: mask[:]})
	if err != nil {
		return 0, nil, err
	}
	epoch := call.Epoch
	if epoch == 0 {
		epoch = n.topology.Committed()
	}
	env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: 0x10, Epoch: epoch, DBID: ref.dbID}
	reply, err := n.serveData(ctx, transport.Handshake{NodeID: call.From}, transport.Message{Env: env, Body: payload})
	if err != nil {
		return 0, nil, fmt.Errorf("serving SLOT_COUNT: %w", err)
	}
	if reply == nil {
		return 0, nil, fmt.Errorf("SLOT_COUNT was answered with no message")
	}
	return reply.Env.Kind, reply.Body, nil
}

// SetCountOwnerTimeoutForTest changes how long a count waits for one owner and returns the
// function that restores it, so a test of a silent owner does not wait the real bound.
func SetCountOwnerTimeoutForTest(wait time.Duration) (restore func()) {
	before := countOwnerTimeout
	countOwnerTimeout = wait
	return func() { countOwnerTimeout = before }
}

// CountOwnerTimeoutForTest is the bound a count puts on one owner's answer.
func CountOwnerTimeoutForTest() time.Duration { return countOwnerTimeout }

// ServeSlotListForTest delivers one SLOT_LIST (kind 0x0E) for the slots of call.Slots to this
// node's data channel, as the peer mux would, and returns the reply's kind and body. Want and
// MaxBytes are generous, so one call returns every document in the slots.
func (n *Node) ServeSlotListForTest(ctx context.Context, call SlotCountCall) (replyKind byte, body []byte, err error) {
	ref, err := n.bucket(ctx, call.Database, call.Bucket)
	if err != nil {
		return 0, nil, err
	}
	var mask cluster.SlotMask
	for _, slot := range call.Slots {
		mask.Set(slot)
	}
	payload, err := EncodeSlotList(SlotListRequest{DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, Mask: mask[:], Want: maxPageLimit, MaxBytes: pageBytes})
	if err != nil {
		return 0, nil, err
	}
	epoch := call.Epoch
	if epoch == 0 {
		epoch = n.topology.Committed()
	}
	env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: KindSlotList, Epoch: epoch, DBID: ref.dbID}
	reply, err := n.serveData(ctx, transport.Handshake{NodeID: call.From}, transport.Message{Env: env, Body: payload})
	if err != nil {
		return 0, nil, fmt.Errorf("serving SLOT_LIST: %w", err)
	}
	if reply == nil {
		return 0, nil, fmt.Errorf("SLOT_LIST was answered with no message")
	}
	return reply.Env.Kind, reply.Body, nil
}

// DecodeSlotListAnswerForTest reads a SLOT_LIST_REPLY body and returns how many entries it holds,
// or the refusal it carries.
func DecodeSlotListAnswerForTest(body []byte) (entries int, err error) {
	reply, err := decodeSlotListAnswer(body)
	return len(reply.Entries), err
}

// SetDropCrashAfter makes the drops this node runs for a caller (DropBucket, StartDropBucket) end
// with crash's error after the step it names; nil removes it. It swaps in a fresh DropBucket with
// DropBucket.crashAfter set, so the sweep loop, which holds the node's first one, is never stopped
// by it and never reads a field a test writes.
func (n *Node) SetDropCrashAfter(crash func(step string) error) {
	dropper := n.newDropper()
	dropper.crashAfter = crash
	n.dropper = dropper
}

// PendingBucketRecords counts the 'b' records (dropped buckets still to sweep or to free) this
// node holds, paged to the end.
func (n *Node) PendingBucketRecords() (int, error) {
	count := 0
	var after []byte
	for {
		page, err := n.retire.recordPage(reclaimBucketKind, after)
		if err != nil {
			return 0, err
		}
		count += len(page)
		if len(page) < recordPage {
			return count, nil
		}
		after = page[len(page)-1]
	}
}

// FinishSwept runs the hook the sweep loop runs once a dropped bucket's last pair is swept: it
// frees the name and then the id.
func (n *Node) FinishSwept(ctx context.Context, dbID, bucketID uint64) error {
	return n.dropper.finishSwept(ctx, dbID, bucketID)
}

// ServeForwardRewriteForTest delivers to this node's data channel, as the peer mux would, the
// FORWARD_REWRITE another member sends for step kind of bucket name (id bucketID) of database db,
// and returns what that member reads from the reply. It lets package wire_test put a forwarded
// step in front of a member of a real ring that does not own the step's key. change is the alter's
// change for a RewriteAlterPending frame and is ignored by the other kinds.
func (n *Node) ServeForwardRewriteForTest(ctx context.Context, db, name string, bucketID uint64, kind RewriteKind, change ...AlterChange) (WriteAnswer, error) {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return WriteAnswer{}, err
	}
	spec := RewriteSpec{Kind: kind, BucketID: bucketID, Name: name}
	if len(change) > 0 {
		spec.Change = change[0]
	}
	op, err := rewriteOp(spec, n.topology.Published(dbID))
	if err != nil {
		return WriteAnswer{}, err
	}
	body, err := EncodeForwardRewriteBody(WriteRequest{Op: op, RequestID: [16]byte{0x11, 0x29, 5}, Hop: 1, RewriteSpec: &spec})
	if err != nil {
		return WriteAnswer{}, err
	}
	env := transport.Envelope{
		Slot: storage.SlotOf(storage.PlacementKey(db, systemBucketName, op.EncID)), DBID: dbID,
		Epoch: n.topology.Committed(), StateSeq: uint64(n.raft.StateSeq()),
	}
	reply, err := n.serveForwardRewrite(ctx, env, body)
	if err != nil {
		return WriteAnswer{}, fmt.Errorf("the data channel answered the frame with an error, not a reply: %w", err)
	}
	answer, _, err := DecodeForwardRewriteReply(reply.Body, kind)
	return answer, err
}

// BucketByIDForTest resolves a keyed request's bucket id the way the ring server does, with every
// database admitted, so package wire_test can see the answer a keyed miss gets.
func (n *Node) BucketByIDForTest(ctx context.Context, bucketID uint64) error {
	_, err := n.bucketByID(ctx, bucketID, func(string, string) error { return nil })
	return err
}

// OutcomeOfForTest is the write_outcome word an error tree carries, "" when no node of it carries one.
func OutcomeOfForTest(err error) string {
	word, _ := outcomeOf(err)
	return word
}

// ReadIndexRoundsForTest is the number of cluster read-index rounds this node has started.
func (n *Node) ReadIndexRoundsForTest() uint64 {
	n.cl.readIndex.mu.Lock()
	defer n.cl.readIndex.mu.Unlock()
	return n.cl.readIndex.started
}

// ExpiryTableForTest is the expiry declaration the sweep would judge an entry of bucketID by on this node.
func (n *Node) ExpiryTableForTest(db, bucketID uint64) (cluster.AdmittedExpire, bool) {
	return n.expiryTable(storage.ExpiryEntry{DBID: db, BucketID: bucketID}, lookOutside)
}

// DeclFetchesForTest is the number of keyed declaration reads this node has issued.
func (n *Node) DeclFetchesForTest() uint64 { return n.fetcher.Stats().Fetches }

// SetStampObserverForTest makes observer hear every by-name write's table version and stamped declaration
// version until the returned function runs (BUG-1186). It is process-global: tests that use it do not run
// in parallel.
func SetStampObserverForTest(observer func(db string, tableVersion, stamped int64)) (restore func()) {
	stampObserver = observer
	return func() { stampObserver = nil }
}

// PublishedSchemaForTest is the schema version this node publishes for database dbID.
func (n *Node) PublishedSchemaForTest(dbID uint64) int64 { return n.topology.Published(dbID) }

// DescribeCommittedForTest answers as the ring handler answers a create or an alter of bucket whose run
// has committed on n: the read behind that reply, with nothing proposed first. It lets package wire_test
// put the node between "applied" and "published" before the read, which a real statement leaves only
// when its reply was lost and the effect was found in the committed state (BUG-1186).
func (n *Node) DescribeCommittedForTest(ctx context.Context, cmd, db, bucket string) (RingAdminReply, error) {
	server := &ringServer{node: n, authz: u70AllowAll{}}
	return server.describeCommitted(ctx, cmd, db, bucket)
}

// DeclarationForTest is the stored declaration of bucket name in database db, read from its owner and
// never from this node's cache, with the schema version this node has committed.
func (n *Node) DeclarationForTest(ctx context.Context, db, name string) (decl machine.Declaration, committed int64, err error) {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return machine.Declaration{}, 0, err
	}
	decl, _, found, err := n.fetcher.Read(ctx, dbID, name)
	if err != nil {
		return machine.Declaration{}, 0, err
	}
	if !found {
		return machine.Declaration{}, 0, fmt.Errorf("bucket %q in database %q has no declaration", name, db)
	}
	return decl, n.committedSchema(dbID), nil
}

// TableForTest is the field table this node serves bucket name of database db with: its own cached
// declaration at its own published version.
func (n *Node) TableForTest(ctx context.Context, db, name string) (machine.FieldTable, error) {
	ref, err := n.bucket(ctx, db, name)
	return ref.table, err
}

// LeaderStateCounts is what LeaderStateCountsForTest reports: this node's own lease rounds as
// leader, those the G1 check refused, the longest run of refusals by a state machine that did not
// move, the handovers started, and the peers' lease requests refused by G1.
type LeaderStateCounts struct {
	Rounds, Refused, RefusedBarrier, HandOvers, GrantRefusals uint64
	LongestRun                                                int64
}

// LeaderStateCountsForTest reads this node's counts (no metric carries them).
func (n *Node) LeaderStateCountsForTest() LeaderStateCounts {
	counts := &n.cl.leaderState
	return LeaderStateCounts{
		Rounds: counts.rounds.Load(), Refused: counts.refused.Load(), RefusedBarrier: counts.refusedBarrier.Load(), HandOvers: counts.handOvers.Load(),
		GrantRefusals: n.cl.ctrl.GrantRefusals(), LongestRun: counts.longestRun.Load(),
	}
}

// LeaderStateMissingForTest is this node's G1 check as its renewer reads it (cluster.Raft.LeaderStateMissing).
func (n *Node) LeaderStateMissingForTest() (applied bool, missing uint64) {
	return n.raft.LeaderStateMissing()
}

// StateCoversForTest reports whether this node's state machine holds log index target (cluster.Raft.StateCovers).
func (n *Node) StateCoversForTest(target uint64) bool { return n.raft.StateCovers(target) }

// HoldPairLockForTest holds the lock of pair (slot, db) on this node, creating the pair if it holds
// none, until release runs; it returns once the lock is held. A schema bump's publication on this
// node waits for it, so the node's state machine stops at that bump. release is idempotent.
func (n *Node) HoldPairLockForTest(slot uint16, db uint64) (release func()) {
	held, done := make(chan struct{}), make(chan struct{})
	go n.pairs.With(slot, db, func(*cluster.Pair) {
		close(held)
		<-done
	})
	<-held
	var once sync.Once
	return func() { once.Do(func() { close(done) }) }
}

// AppliedCommittedForTest is cluster.Raft.AppliedCommitted on this node.
func (n *Node) AppliedCommittedForTest() bool { return n.raft.AppliedCommitted() }

// DeclCacheEntriesForTest is how many declarations this node's cache holds.
func (n *Node) DeclCacheEntriesForTest() int { return n.fetcher.Stats().Entries }

// HandOverForTest gives Raft leadership to another voter, as a stop does (cluster.Raft.HandOver).
func (n *Node) HandOverForTest() (string, error) { return n.raft.HandOver() }

// DeclCopiesForTest is the copy set of a declaration slot of database db, owner first.
func (n *Node) DeclCopiesForTest(slot uint16, db uint64) []string {
	row, ok := n.topology.Database(db)
	if !ok {
		return nil
	}
	var ids []string
	for _, member := range n.topology.Table().Copies(slot, row.RF) {
		ids = append(ids, member.ID)
	}
	return ids
}
