package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The doors of the router (spread MVP note, section 2.1): where a client's
// operation on a spread template is handed to the router instead of being
// applied to, or answered from, the template's store.

// localSpreadDoor is the router's door on a node that does not route: one with
// no cluster (zero config), or alone on its ring. Every part is on this node
// and is written through Server.fencedDispatch, which takes the part's fence
// (the router holds none), and read through Server.dispatchInFence's read
// door. A mark is confirmed once its local apply is committed: there is no
// other copy to wait for (declared factor 1 on a node with no cluster; a node
// alone on its ring holds the only copy), and the client's answer is synced
// with it, under the frame's one acknowledgeDurably.
type localSpreadDoor struct {
	s *Server
}

func (d localSpreadDoor) prepare(_ context.Context, frame *transport.Frame, bucket string) (ReplEntry, error) {
	return ReplEntry{Op: int32(frame.Opcode), Bucket: bucket, Payload: frame.Payload}, nil
}

func (d localSpreadDoor) markTemplate(ctx context.Context, entry ReplEntry, _ placementKey) (ReplResponse, int, int, error) {
	reply, err := d.s.fencedDispatch(ctx, transport.NewFrame(transport.Opcode(entry.Op), entry.Payload))
	if err != nil {
		return ReplResponse{}, 0, 1, err
	}
	return ReplResponse{Opcode: int32(reply.Opcode), Payload: reply.Payload}, 1, 1, nil
}

func (d localSpreadDoor) dropTemplate(ctx context.Context, entry ReplEntry, _ placementKey, _ WriteConcernLevel) (ReplResponse, error) {
	reply, err := d.s.fencedDispatch(ctx, transport.NewFrame(transport.Opcode(entry.Op), entry.Payload))
	if err != nil {
		return ReplResponse{}, err
	}
	return ReplResponse{Opcode: int32(reply.Opcode), Payload: reply.Payload}, nil
}

func (d localSpreadDoor) writePart(ctx context.Context, _ string, entry ReplEntry, _ WriteConcernLevel) (ReplResponse, error) {
	reply, err := d.s.fencedDispatch(ctx, transport.NewFrame(transport.Opcode(entry.Op), entry.Payload))
	if err != nil {
		return ReplResponse{}, err
	}
	return ReplResponse{Opcode: int32(reply.Opcode), Payload: reply.Payload}, nil
}

func (d localSpreadDoor) readPart(ctx context.Context, frame *transport.Frame, _, _ string) (*transport.Frame, error) {
	return d.s.dispatchInFence(ctx, frame)
}

// recordedPartOf reads a local part's part_of, which no owner precheck reads
// at this door: an existing part of another incarnation is an orphan.
func (d localSpreadDoor) recordedPartOf(database, part string) (uint64, bool, error) {
	if !d.s.bucketStoreOpen(database, part) {
		return 0, true, nil
	}
	_, partOf, err := d.s.partFieldsOf(database, part)
	return partOf, true, err
}

// lostPart at the one-member door: every part is on this node, so there is no
// other node to bring back.
func (d localSpreadDoor) lostPart(database, bucket, _ string, write bool) error {
	nothing := "nothing was returned"
	if write {
		nothing = "nothing was stored"
	}
	return withOutcome(outcomeNotApplied, &sentencedError{cause: ErrSpreadPartLost, message: fmt.Sprintf(
		"Some documents of bucket %q (database %q) are in a part that is not held on this node, the only node that holds the bucket; %s. "+
			"They cannot be read from another node: restore them from a dump of the bucket taken before they were lost.",
		bucket, database, nothing)})
}

// awaitsTakeOver at the one-member door: the node holds the only copy of every
// template, so there is none it has yet to take over.
func (d localSpreadDoor) awaitsTakeOver(_, _ string, _ placementKey) error {
	return nil
}

// routeSpreadAtOneMember is the router at the one-member door
// (Server.dispatchInFence): a node with no cluster, or alone on its ring. A
// write comes here after admitAtOneMemberDoor and before the fence, its ids
// minted as Cluster.prepareClientWrite mints them; a read comes here in place
// of the local dispatch. routed is false for anything that is not a client's
// operation on a spread template held here.
func (s *Server) routeSpreadAtOneMember(ctx context.Context, frame *transport.Frame, database, bucket string) (answer *transport.Frame, routed bool) {
	if !s.spreadTemplateHeld(database, bucket) || spreadClassOf(frame.Opcode) == spreadPassThrough {
		return nil, false
	}
	if routerGateHeld(ctx, placementOf(database, bucket)) {
		return nil, false
	}
	template, err := s.loadSpreadTemplate(database, bucket)
	if err != nil {
		return errorFrame(frame, withOutcome(outcomeNotApplied, err)), true
	}
	router := spreadRouter{s: s, door: localSpreadDoor{s: s}, t: template}
	if !replicationRequired(frame.Opcode) {
		reply, err := router.routeRead(ctx, frame)
		if err != nil {
			return errorFrame(frame, err), true
		}
		return reply, true
	}
	payload := frame.Payload
	resolved, err := resolveDocumentIDs(frame.Opcode, payload)
	if err != nil {
		return errorFrame(frame, withOutcome(outcomeNotApplied, err)), true
	}
	if resolved != nil {
		payload = resolved
	}
	resp, err := router.routeWrite(ctx, ReplEntry{Op: int32(frame.Opcode), Bucket: bucket, Payload: payload}, 0)
	if err != nil {
		return errorFrame(frame, err), true
	}
	return transport.NewFrameWithID(transport.Opcode(resp.Opcode), frame.RequestID, resp.Payload), true
}

// dispatchRoutingSpread is Server.dispatch for a read at the one-member door,
// with a spread template's read routed instead.
func (s *Server) dispatchRoutingSpread(ctx context.Context, frame *transport.Frame, meta frameMeta) (*transport.Frame, error) {
	if bucket, database, err := scopeOfFrame(frame, meta); err == nil && bucket != "" {
		if answer, routed := s.routeSpreadAtOneMember(ctx, frame, database, bucket); routed {
			return answer, nil
		}
	}
	return s.dispatch(ctx, frame)
}

// partCreateAnswer is the answer to the router's create of a part: a
// CreateBucketResponse's success and message, plus, when the create met a
// part held from another incarnation, that incarnation. It is the router's
// alone, so CreateBucketResponse, which every client reads, gains nothing.
type partCreateAnswer struct {
	Success bool   `bson:"success"`
	Message string `bson:"message,omitempty"`
	PartOf  uint64 `bson:"part_of,omitempty"`
}

// ErrSpreadRecreated is under the refusal of a client's write that passed the
// router's check while its bucket was whole and reached the bucket's fence
// after it was dropped and created again spread: nothing was stored, and a
// retry is routed.
var ErrSpreadRecreated = errors.New("the bucket was created again spread while the write waited")

// spreadTemplateUnderFence is the doors' re-check inside the bucket's fence
// (Cluster.applyOwned, Server.dispatchInFence): the router's own check ran
// before the fence, so a drop and a spread create of the name can land between
// the two. A client's operation that would now meet a spread template is
// refused, retryable and not applied; the router's own template writes carry
// its gate and pass, and so does a create of the name. Under the fence a drop
// cannot land, so the answer holds until the apply. One registry lookup.
func (s *Server) spreadTemplateUnderFence(ctx context.Context, op transport.Opcode, database, bucket string, key placementKey) error {
	if bucket == "" || spreadClassOf(op) == spreadPassThrough || routerGateHeld(ctx, key) || !s.spreadTemplateHeld(database, bucket) {
		return nil
	}
	return withOutcome(outcomeNotApplied, &sentencedError{cause: ErrSpreadRecreated, message: fmt.Sprintf(
		"Bucket %q (database %q) was dropped and created again as a spread bucket while this %s waited; nothing was stored. Retry it.",
		bucket, database, op)})
}
