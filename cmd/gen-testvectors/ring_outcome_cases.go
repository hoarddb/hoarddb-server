package main

import (
	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// writeOutcomeVectors are the two write acknowledgements that are not applied: one whose concern
// wait ran out, answered applied_degraded, and one by a node that can no longer vouch that the
// write reached enough copies, answered unknown. They replace the samples the corpus loses with
// the legacy-only decode rows (vectors-ring-only-plan section 5). No ring row is a TIMEOUT and no
// ring error payload carries write_outcome: a concern wait that runs out degrades the ack instead,
// and a node that cannot vouch says so on the ack, so the outcome a driver branches on is only ever
// read from RING_REPLY. Built with the server's own encoder and read back by its own decoder, like
// every other ring row.
func (b *ringBuilder) writeOutcomeVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	insert := wire.RingKeyedRequest{Prologue: wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000},
		Op: hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, Class: hc.OpInsert, EncID: encID, IDValue: ringStringValue("ada"),
			Fields: []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}}}
	request := b.must(wire.EncodeRingKeyed(insert))
	position := hc.Position{Epoch: 4, Seq: 98213}
	oneCopy := int32(1)
	b.exchange("ring store: a write acknowledged applied_degraded", "A write whose concern wait ran out: the record is durable on the node that ordered it and on fewer copies than the concern needs, so write_outcome is applied_degraded and copies_confirmed is below the replication factor. It is an acknowledgement, not a failure: the record holds its position and the other copies catch up from it, so never resend it. The ring has no TIMEOUT code, because this is what a wait that runs out answers.",
		transport.OpRingKeyed, nil, request, ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "applied_degraded", CopiesConfirmed: &oneCopy, ServedBy: "node-a",
			Position: &position, ID: ringReplyID("ada")}))))
	b.exchange("ring store: a write whose outcome is unknown", "A node that can no longer vouch for its own write: it lost the lease that let it order the slot, or it is no longer the owner and the copy that is now owner has not acked the position, or it began to stop while the concern waited. The record is durable where it was written; what the node cannot say is whether it reached enough copies, so write_outcome is unknown and copies_confirmed is what it last heard. Read the record back before resending, because a resend may duplicate it. This is never an ERROR: the outcome is on the acknowledgement.",
		transport.OpRingKeyed, nil, request, ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "unknown", CopiesConfirmed: &oneCopy, ServedBy: "node-a",
			Position: &position, ID: ringReplyID("ada")}))))
}
