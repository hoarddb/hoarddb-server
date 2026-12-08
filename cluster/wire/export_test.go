package wire

import (
	"context"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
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
