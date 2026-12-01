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

// A count is a bucket's count, not the share of the node that was asked: the entry node splits the
// 8192 slots by owner, asks each owner for its own slots with SLOT_COUNT (0x10) and adds the
// answers, so a slot is counted once, from its owner, however many copies hold it. The planning
// is cluster.Coordinator.Count; the types below give it this node's table, its resolved bucket and
// its way to reach an owner.

// countRefreshWait is how long a count waits before it asks again after an owner refused it for
// another epoch or for a slot it does not own: the two nodes apply the same membership change
// within a moment, and the second ask runs against the table both have by then.
const countRefreshWait = 150 * time.Millisecond

// countOwnerTimeout bounds one call to one owner, only so that an owner that holds its sockets open
// and never answers is named in the refusal instead of the whole count running into the caller's
// deadline. A scan costs the owner's documents, so a healthy owner of a large bucket legitimately
// takes long: the bound is generous, and the caller's own deadline is the limit that matters. A
// variable so a test of a silent owner does not wait the real bound.
var countOwnerTimeout = 60 * time.Second

// countTopology is the committed table of this node, as the coordinator reads it.
type countTopology struct{ node *Node }

func (t countTopology) Epoch() uint64             { return t.node.topology.Committed() }
func (t countTopology) Table() *cluster.SlotTable { return t.node.topology.Table() }

// Refresh waits for the table to settle: this node's table follows the committed state on its
// own, so there is nothing to fetch, only a moment to let a peer that is one apply behind catch up.
func (t countTopology) Refresh(ctx context.Context) error {
	wait := time.NewTimer(countRefreshWait)
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("waiting for the slot table to settle: %w", ctx.Err())
	case <-wait.C:
		return nil
	}
}

// countBucketTarget answers the coordinator's name lookup with the bucket the caller resolved.
type countBucketTarget struct{ target cluster.BucketTarget }

func (r countBucketTarget) Resolve(context.Context, string, string) (cluster.BucketTarget, error) {
	return r.target, nil
}

// countOwners reaches the owner of a group of slots: this node's own scanner for itself, a
// SLOT_COUNT call for a peer.
type countOwners struct {
	node             *Node
	database, bucket string
}

func (o countOwners) ScanCount(ctx context.Context, owner cluster.Member, req cluster.SlotCountRequest) (int64, error) {
	if owner.ID == o.node.topology.Self() {
		return o.node.countSlots(ctx, req)
	}
	if o.node.cl == nil || o.node.cl.links == nil {
		return 0, fmt.Errorf("this node has no peer links to ask %s", owner.ID)
	}
	askCtx, cancel := context.WithTimeout(ctx, countOwnerTimeout)
	defer cancel()
	count, err := o.node.cl.links.ScanCount(askCtx, owner.ID, req)
	if err != nil && ctx.Err() == nil && askCtx.Err() != nil {
		return 0, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"count %s.%s: %s did not answer within %d s, so a partial result would look complete. Nothing was returned. "+
				"A large bucket can take longer: retry with a longer deadline, or run 'nodes' to see whether %s is up",
			o.database, o.bucket, owner.ID, int(countOwnerTimeout/time.Second), owner.ID)}
	}
	return count, err
}

// ScanList is part of cluster.OwnerScanner. A list does not fan out (BUG-0765 family): the
// coordinator's Count never calls it, and refusing keeps a later caller from reading one node's share as
// the whole.
func (o countOwners) ScanList(context.Context, cluster.Member, cluster.SlotListRequest) (cluster.SlotListReply, error) {
	return cluster.SlotListReply{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "a list is not sent to other owners in this build. List through the node that owns the slots"}
}

// countBucket returns the number of live documents of the bucket that match filter, summed over
// the owners of its slots.
func (n *Node) countBucket(ctx context.Context, ref bucketRef, filter []byte) (int64, error) {
	info, ok := n.topology.Database(ref.dbID)
	if !ok {
		return 0, codedLookup(fmt.Errorf("counting %s.%s: database %q left the committed state while the count ran, so its buckets are gone. Nothing was counted. Run 'show databases' to list what exists: %w", ref.db, ref.name, ref.db, ErrBucketNotFound))
	}
	coordinator := cluster.NewCoordinator(cluster.CoordinatorConfig{
		Topology: countTopology{node: n},
		Scanner:  countOwners{node: n, database: ref.db, bucket: ref.name},
		Buckets:  countBucketTarget{target: cluster.BucketTarget{DatabaseID: ref.dbID, BucketID: ref.entry.Decl.BucketID, RF: info.RF}},
	})
	response, err := coordinator.Count(ctx, cluster.CountRequest{Database: ref.db, Bucket: ref.name, Filter: filter})
	if err != nil {
		return 0, err
	}
	return response.Count, nil
}

// countSlots counts the documents in the slots of req.Mask on this node alone. The caller names
// slots this node owns; the scanner's gate refuses any it does not.
func (n *Node) countSlots(ctx context.Context, req cluster.SlotCountRequest) (int64, error) {
	owned := ownedSlots(n.topology, req.DBID)
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		if req.Mask.Has(slot) && owned.Has(slot) {
			n.own.Acquire(slot, req.DBID)
		}
	}
	count, err := n.scanner.Count(ctx, req)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return 0, err // already worded for the caller, with the fix
	}
	if err != nil {
		return 0, fmt.Errorf("counting the slots of bucket %d on %s: %w", req.BucketID, n.topology.Self(), err)
	}
	return count, nil
}

// serveSlotCount answers a peer's SLOT_COUNT: the documents in the slots of the mask, at the
// epoch the envelope carries. A refusal (NOT_OWNER, STALE_EPOCH, a hold) is returned as the
// reply body in the refusal form of the forwards, so the asking node refreshes and asks again
// instead of reading a number.
func (n *Node) serveSlotCount(ctx context.Context, env transport.Envelope, body []byte) (*transport.Message, error) {
	req, err := DecodeSlotCount(body)
	if err != nil {
		return nil, err
	}
	scan := cluster.SlotCountRequest{Epoch: env.Epoch, DBID: req.DBID, BucketID: req.BucketID, Filter: req.Filter}
	copy(scan.Mask[:], req.Mask)
	count, err := n.countSlots(ctx, scan)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return n.reply(KindSlotCountReply, env, EncodeForwardRefusal(refusal)), nil
	}
	if err != nil {
		return nil, err
	}
	raw, err := EncodeSlotCountReply(SlotCountReply{Count: count})
	if err != nil {
		return nil, err
	}
	return n.reply(KindSlotCountReply, env, raw), nil
}

// decodeSlotCountAnswer reads a SLOT_COUNT_REPLY body: the count, or the refusal the owner sent in
// its place. A count body is a BSON document, whose first byte is its length (20 here), so the
// refusal marker 1 cannot be one.
func decodeSlotCountAnswer(body []byte) (int64, error) {
	if len(body) > 0 && body[0] == forwardRefused {
		return 0, decodeForwardRefusal(&peerReader{rest: body[1:], what: "SLOT_COUNT_REPLY"})
	}
	reply, err := DecodeSlotCountReply(body)
	if err != nil {
		return 0, err
	}
	return reply.Count, nil
}

// slotCountNotServed is the owner's answer from a build that predates SLOT_COUNT on the data channel.
func slotCountNotServed(owner string, cause error) error {
	var wireErr *transport.WireError
	if errors.As(cause, &wireErr) && strings.Contains(wireErr.Message, "does not serve kind 0x10") {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s runs a build that cannot answer a count for the whole bucket, so no count was returned (a count from the other nodes alone would look complete and be short). "+
				"Run 'nodes' to see which builds the members run, upgrade every member to the same release, then run the count again", owner)}
	}
	return nil
}
