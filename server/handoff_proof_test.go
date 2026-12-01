package server

import (
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// T-133 (spec §20.16): the proof of §20.6's invariant as a test. T-106's
// harness — eight writers at one, majority and all, a FIFO bucket and a hash
// bucket, retention passes every 50 ms over 256-byte log segments, checkpoints
// that freeze delivery and read each node's own store with multiplicity — run
// through four owner changes on four founders at factor 3. Unlike T-106, each
// change lands while the writers write, so entries are in flight across it.

// proofAck is one write a client was told succeeded: how many copies the
// answer said hold it, and which node owned the bucket on the coordinator's
// ring both before the write was sent and when it was answered.
type proofAck struct {
	confirmed  int32
	ownerAtAck string
	// ownerAtSend is the coordinator ring's owner when the write was sent
	// (ownerAtAck is "" when that owner changed before the answer, so which
	// node answered is unknown).
	ownerAtSend string
	// forwardedTo is the node the coordinator actually forwarded the write
	// to (BUG-0547); "" when the coordinator answered it as the owner.
	forwardedTo string
}

// mayBeLostAtOne reports whether an acknowledgement is one spec §20.6 lets
// a removed owner take with it: a write answered copies_confirmed 1 whose
// answering owner is a node removed while stopped. heldByRunningNode is
// whether any running node holds the write.
//
// The spec's row is keyed on copies_confirmed 1, "acknowledged at one, or
// copies_confirmed: 1", so a majority or all write answered 1 is covered:
// the proof's majority writers are answered 1 in the killed-owner phase,
// and a write answered 2 or more is not. The exemption needs positive
// evidence of the answerer: the ring's owner when that did not change in
// flight; when it did, the node the coordinator actually forwarded the
// write to, and only if no running node holds the write (a new owner that
// had answered would hold it). The sender's owner is not evidence: after an
// owner change the coordinator may have forwarded to the new owner, which
// is why BUG-0547 added the forward target.
func mayBeLostAtOne(ack proofAck, removedStopped map[string]bool, heldByRunningNode bool) bool {
	if ack.confirmed != 1 {
		return false
	}
	answerer := ack.ownerAtAck
	if answerer == "" && !heldByRunningNode {
		answerer = ack.forwardedTo
	}
	return answerer != "" && removedStopped[answerer]
}

// queueOrder is a FIFO bucket's element ids in one node's own store, in the
// order the node serves them; nil when the node holds no copy.
func queueOrder(node *testNode, bucket string) ([]string, error) {
	if !node.server.core.bucketStoreOpen(testDatabase, bucket) {
		return nil, nil
	}
	held, snap, err := node.server.core.resolveForRead(testDatabase, bucket)
	if err != nil {
		return nil, fmt.Errorf("resolving %s on %s: %w", bucket, node.addr, err)
	}
	defer snap.Discard()
	var ids []string
	walkErr := held.queueStore.Walk(func(entry []byte) error {
		id, ok := bson.Raw(entry).Lookup("_id_").StringValueOK()
		if !ok {
			return fmt.Errorf("an element of %s on %s has no _id_", bucket, node.addr)
		}
		ids = append(ids, id)
		return nil
	})
	if walkErr != nil {
		return nil, fmt.Errorf("walking %s on %s: %w", bucket, node.addr, walkErr)
	}
	return ids, nil
}
