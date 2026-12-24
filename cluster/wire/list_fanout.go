package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// A listing that must be complete (show buckets, BUG-0765) is read from every owner, not from the
// node that was asked: the entry node splits the 8192 slots by owner, sends each owner one
// SLOT_LIST (0x0E) for its slots and merges the pages by (slot, encoded id), which is
// cluster.Coordinator.List. A page costs one request per other owner, O(members), whatever the
// number of buckets; the cursor is the same stateless one a single node issues.

// listPageAcrossOwners returns one page of a bucket's documents across every owner of its slots,
// in (slot, encoded id) order. Unlike Node.ListPage, which reads this node's slots, the page is
// the bucket's, whichever node is asked; an owner that cannot answer refuses the page and is named.
func (n *Node) listPageAcrossOwners(ctx context.Context, req pageRequest) (ListPage, error) {
	ref := req.ref
	limit, err := pageLimit(req.limit, ref)
	if err != nil {
		return ListPage{}, err
	}
	info, ok := n.topology.Database(ref.dbID)
	if !ok {
		return ListPage{}, codedLookup(fmt.Errorf("listing %s.%s: database %q left the committed state while the listing ran, so its buckets are gone. Nothing was listed. Run 'show databases' to list what exists: %w", ref.db, ref.name, ref.db, ErrBucketNotFound))
	}
	coordinator := cluster.NewCoordinator(cluster.CoordinatorConfig{
		Topology: countTopology{node: n},
		Scanner:  countOwners{node: n, database: ref.db, bucket: ref.name, verb: "list"},
		Buckets:  countBucketTarget{target: cluster.BucketTarget{DatabaseID: ref.dbID, BucketID: ref.entry.Decl.BucketID, RF: info.RF}},
		Limits:   cluster.ScanLimits{DefaultLimit: defaultPageLimit, MaxLimit: maxPageLimit, MaxResultBytes: req.ceiling},
	})
	response, err := coordinator.List(ctx, cluster.ListRequest{Database: ref.db, Bucket: ref.name, Filter: req.filter, Limit: limit, Cursor: req.cursor})
	if err != nil {
		return ListPage{}, err
	}
	return ListPage{Entries: response.Entries, More: response.More, Cursor: response.Cursor}, nil
}

// listSlots lists the slots of req.Mask on this node alone. The caller names slots this node owns;
// the scanner's gate refuses any it does not.
func (n *Node) listSlots(ctx context.Context, req cluster.SlotListRequest) (cluster.SlotListReply, error) {
	if err := n.awaitDatabaseApplied(ctx, req.DBID); err != nil {
		return cluster.SlotListReply{}, err
	}
	owned := ownedSlots(n.topology, req.DBID)
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		if req.Mask.Has(slot) && owned.Has(slot) {
			n.own.Acquire(slot, req.DBID)
		}
	}
	reply, err := n.scanner.List(ctx, req)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return cluster.SlotListReply{}, err // already worded for the caller, with the fix
	}
	if err != nil {
		return cluster.SlotListReply{}, fmt.Errorf("listing the slots of bucket %d on %s: %w", req.BucketID, n.topology.Self(), err)
	}
	return reply, nil
}

// ScanList is part of cluster.OwnerScanner: this node's own scanner for itself, a SLOT_LIST call
// for a peer.
func (o countOwners) ScanList(ctx context.Context, owner cluster.Member, req cluster.SlotListRequest) (cluster.SlotListReply, error) {
	if owner.ID == o.node.topology.Self() {
		return o.node.listSlots(ctx, req)
	}
	if o.node.cl == nil || o.node.cl.links == nil {
		return cluster.SlotListReply{}, fmt.Errorf("this node has no peer links to ask %s", owner.ID)
	}
	askCtx, cancel := context.WithTimeout(ctx, countOwnerTimeout)
	defer cancel()
	reply, err := o.node.cl.links.ScanList(askCtx, owner.ID, req)
	if err != nil && ctx.Err() == nil && askCtx.Err() != nil {
		return cluster.SlotListReply{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s %s.%s: %s did not answer within %d s, so a partial listing would look complete. Nothing was returned. "+
				"Run 'nodes' to see whether %s is up, then run the command again",
			o.verb, o.database, o.bucket, owner.ID, int(countOwnerTimeout/time.Second), owner.ID)}
	}
	return reply, err
}

// serveSlotList answers a peer's SLOT_LIST: one page of the documents in the slots of the mask, at
// the epoch the envelope carries. A refusal (NOT_OWNER, STALE_EPOCH, a hold) is the reply body in
// the refusal form of the forwards, so the asking node refreshes and asks again.
func (n *Node) serveSlotList(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	req, err := DecodeSlotList(body)
	if err != nil {
		return nil, err
	}
	scan := cluster.SlotListRequest{
		Epoch: env.Epoch, DBID: req.DBID, BucketID: req.BucketID, Filter: req.Filter,
		ResumeSlot: req.ResumeSlot, ResumeID: req.ResumeID, Want: int(req.Want), MaxBytes: req.MaxBytes,
		Snapshot: req.Snapshot,
	}
	copy(scan.Mask[:], req.Mask)
	if refusal := n.refusedPinnedFromMember(req.Snapshot); refusal != nil {
		return n.reply(KindSlotListReply, env, EncodeForwardRefusal(refusal)), nil
	}
	page, err := n.listSlots(ctx, scan)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(KindSlotListReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	var entries []byte
	for _, entry := range page.Entries {
		if entries, err = AppendSlotRecord(entries, SlotRecord{Slot: entry.Slot, EncID: entry.EncID, Body: entry.Body}); err != nil {
			return nil, err
		}
	}
	raw, err := EncodeSlotListAnswer(SlotListReply{Entries: entries, More: page.More})
	if err != nil {
		return nil, err
	}
	return n.reply(KindSlotListReply, env, raw), nil
}

// The status byte that starts every SLOT_LIST_REPLY body: 0 is an answer and a BSON document of
// entries follows; 1 is a refusal and [code:2][len:4][message] follows. They are the statuses of
// the forwards' replies, so one decoder reads the refusal of both.
const (
	slotListAnswered = forwardAnswered
	slotListRefused  = forwardRefused
)

// EncodeSlotListAnswer returns the SLOT_LIST_REPLY body of an answer: the status byte 0, then the
// BSON document of EncodeSlotListReply. A refusal is EncodeForwardRefusal, which starts with 1.
func EncodeSlotListAnswer(reply SlotListReply) ([]byte, error) {
	raw, err := EncodeSlotListReply(reply)
	if err != nil {
		return nil, err
	}
	return append([]byte{slotListAnswered}, raw...), nil
}

// decodeSlotListAnswer reads a SLOT_LIST_REPLY body: the entries, or the refusal the owner sent in
// their place. The first byte alone says which; any other first byte, or an empty body, is an
// error, never a guess.
func decodeSlotListAnswer(body []byte) (cluster.SlotListReply, error) {
	if len(body) == 0 {
		return cluster.SlotListReply{}, peerRefusal("SLOT_LIST_REPLY is empty; it starts with a status byte, 0 answered or 1 refused")
	}
	switch body[0] {
	case slotListRefused:
		return cluster.SlotListReply{}, decodeForwardRefusal(&peerReader{rest: body[1:], what: "SLOT_LIST_REPLY"})
	case slotListAnswered:
	default:
		return cluster.SlotListReply{}, peerRefusal("SLOT_LIST_REPLY status %d is not 0 answered or 1 refused", body[0])
	}
	reply, err := DecodeSlotListReply(body[1:])
	if err != nil {
		return cluster.SlotListReply{}, err
	}
	records, err := ParseSlotRecords(reply.Entries)
	if err != nil {
		return cluster.SlotListReply{}, err
	}
	entries := make([]cluster.ListEntry, len(records))
	for i, record := range records {
		entries[i] = cluster.ListEntry{Slot: record.Slot, EncID: record.EncID, Body: record.Body}
	}
	return cluster.SlotListReply{Entries: entries, More: reply.More}, nil
}

// slotListNotServed is the owner's answer from a build that does not serve SLOT_LIST.
func slotListNotServed(owner string, cause error) error {
	var wireErr *transport.WireError
	if errors.As(cause, &wireErr) && strings.Contains(wireErr.Message, "does not serve kind 0x0e") {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s runs a build that cannot list for the whole database, so nothing was listed (a list from the other nodes alone would look complete and be short). "+
				"Run 'nodes' to see which builds the members run, upgrade every member to the same release, then run the command again", owner)}
	}
	return nil
}
