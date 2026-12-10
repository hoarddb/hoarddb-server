package main

import (
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// writeOutcomeVectors are the two write acknowledgements that are not applied: one whose concern
// wait ran out, answered applied_degraded, and one by a node that can no longer vouch that the
// write reached enough copies, answered unknown. They replace the samples the corpus loses with
// the legacy-only decode rows (vectors-ring-only-plan section 5). No ring row is a TIMEOUT: a concern
// wait that runs out degrades the ack instead, and a node that cannot vouch says so on the ack. The
// error frame of an UNAVAILABLE write carries its own write_outcome (errorOutcomeVectors). Built with
// the server's own encoder and read back by its own decoder, like every other ring row.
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

// ringErrorOutcomeFields are the members of an OpError that carries write_outcome. The older error rows
// keep their three-member list, so no published row changes.
var ringErrorOutcomeFields = []string{"code", "message", "detail", "write_outcome"}

// errorOutcomeVectors are the rows that show write_outcome on the error frame of an UNAVAILABLE write: one
// per word, a batch whose tail says not_applied, the three refusals a decoder gives a malformed member, and
// the control that a NOT_OWNER may carry it. The rows that exist from before (such as the batch tail that
// does not carry it) stay what an older node writes, which a driver reads as unknown. They are built after
// every other row, so no earlier request id moves.
func (b *ringBuilder) errorOutcomeVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	header := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID, IDValue: ringStringValue("ada"),
		Fields: []hc.FieldOp{{FieldID: 2, Value: ringStringValue("Ada")}}}
	insert, upsert := header, header
	insert.Class, upsert.Class = hc.OpInsert, hc.OpUpsert
	request := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: insert}))
	for _, row := range []struct{ word, name, notes, message string }{
		{wire.WriteNotApplied, "ring error: UNAVAILABLE of a write, not_applied",
			"write_outcome not_applied: the node took no position and wrote nothing (a held pair, a pair that is not ready, a bucket it cannot yet resolve), so the write can be sent again, under the same request id or a new one, and no dedupe window is needed. The member is the last member of the error, after detail, and only UNAVAILABLE carries it. An older node writes the frame without it; read that as unknown.",
			"the insert into app.User was not ordered here because the pair is held for a handoff. Nothing was written. Retry it in a few seconds: a retry with the same request id is safe"},
		{wire.WriteApplied, "ring error: UNAVAILABLE of a write, applied",
			"write_outcome applied: the write took its position and the node could not return its result (here the apply failed after the log append and the pair is replaying). Send the same request id again and the owner answers from its dedupe entry; a new request id would apply the write twice, so never resend a push, pop, take, claim or inc under a new one.",
			"the write to app.User is durable at 4:98213 but applying it failed, so it has no result. Retry it with the same request id to read its answer once the pair has recovered"},
		{wire.WriteUnknown, "ring error: UNAVAILABLE of a write, unknown",
			"write_outcome unknown: the node cannot tell whether the write took effect (a store sync that failed after the commit, a forward whose connection broke, any error the node did not classify). Read the document first, or resend only an idempotent write under the same request id. The absence of the member means the same.",
			"position 4:98213 of request 00a1 is applied, but the node store could not sync it to disk, so whether it survives a restart is not known; retry with the same request id"},
	} {
		b.refused(row.name, row.notes, transport.OpRingKeyed, nil, request,
			wire.RingError{Code: hc.CodeUnavailable, Message: row.message, WriteOutcome: row.word}, "same request id")
	}
	copies, position := int32(1), hc.Position{Epoch: 4, Seq: 98213}
	applied := stamp(wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &position, ID: ringReplyID("ada")})
	notAttempted := wire.RingError{Code: hc.CodeUnavailable, WriteOutcome: wire.WriteNotApplied,
		Message: "operation not attempted: the batch's deadline was spent before it started. It was not applied. Resend the whole frame with the same request id"}
	b.exchange("ring batch: the not-attempted tail carries not_applied", "Each refused operation of a batch carries the write_outcome of its own refusal, inside its error bytes: the operations the deadline never reached say not_applied, and the operation that ran is a reply, which has no error and so no member. The frame stays a RING_REPLY with outcome partial.",
		transport.OpRingBatch, nil, b.must(wire.EncodeRingBatch(wire.RingBatchRequest{Prologue: prologue, Ops: []hc.Op{upsert, upsert, upsert}})), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{Outcome: "partial", Answers: []wire.RingAnswer{{Reply: &applied}, {Error: &notAttempted}, {Error: &notAttempted}}}))))

	for _, row := range []struct {
		name, notes string
		payload     []byte
	}{
		{"ring error refused: write_outcome with a word outside the three", "write_outcome is not_applied, applied or unknown. Any other word, applied_degraded included (a degraded data write is a success), is not an error a driver may act on.",
			ringDoc("code", int32(hc.CodeUnavailable), "message", "the write may not have been applied", "write_outcome", "maybe")},
		{"ring error refused: write_outcome empty", "An empty write_outcome is refused: the member is absent when the server has nothing to say, never written empty.",
			ringDoc("code", int32(hc.CodeUnavailable), "message", "the write may not have been applied", "write_outcome", "")},
		{"ring error refused: write_outcome before detail", "write_outcome is the last member of the error, after detail. Placed before it the payload has no canonical layout and is refused, on any code.",
			ringDoc("code", int32(hc.CodeNotOwner), "message", "slot 5737 belongs to node-b", "write_outcome", "not_applied",
				"detail", bson.D{{Key: "owner", Value: "node-b"}, {Key: "owner_addr", Value: "192.0.2.2:4433"}, {Key: "epoch", Value: int64(4)}, {Key: "slot", Value: int32(5737)}})},
	} {
		refusal, err := wire.DecodeRingError(row.payload)
		if err == nil || !strings.Contains(err.Error(), "write_outcome") {
			b.fail("%s: the server's decoder answered %v (%+v), want a refusal that names write_outcome", row.name, err, refusal)
			continue
		}
		b.vectors = append(b.vectors, vector{Name: row.name, Group: ringGroup, Kind: "refuse", Status: "frozen", Notes: row.notes, Topology: "static", Replay: boolPointer(false),
			Refuse:   &vectorRefusal{Direction: "error", Code: int(hc.CodeInvalidArgument), Name: hc.CodeInvalidArgument.String()},
			Response: b.responseOf(transport.OpError, ringErrorOutcomeFields, row.payload)})
	}
	b.refused("ring error: write_outcome on another code decodes", "The decoder takes write_outcome on any code, after detail, though a server writes it on UNAVAILABLE only: a later widening to another code is not a wire change. A driver ignores a member it has no use for on a code it does not branch on.",
		transport.OpRingKeyed, nil, request, wire.RingError{Code: hc.CodeNotOwner, Message: "slot 5737 belongs to node-b",
			Detail: &hc.Detail{Owner: "node-b", OwnerAddr: "192.0.2.2:4433", Epoch: 4, Slot: 5737}, WriteOutcome: wire.WriteNotApplied}, "node-b")
}

// adminOutcomeVectors are the rows that show write_outcome on the error frame of a create_bucket. A create is
// two writes (the reverse-index document, then the declaration), and the word describes one attempt: only a
// refusal before the first write says not_applied, and a refusal after it says unknown, because the first
// write is already stored. They are built after every other row, so no earlier request id moves.
func (b *ringBuilder) adminOutcomeVectors() {
	request := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateBucket, Database: "app", Name: "User",
		Fields: []wire.RingAdminField{{Name: "Name", Type: "string"}, {Name: "Purchases", Type: "fifoStore"}}}))
	for _, row := range []struct{ word, name, notes, message string }{
		{wire.WriteNotApplied, "ring admin: create_bucket that did not start",
			"write_outcome not_applied on a create_bucket: the first write of the create (the reverse-index document) was refused before it took a position, so nothing was stored and the same create can be sent again. This is the only step of a create that may say not_applied; the member is the last member of the error and only UNAVAILABLE carries it.",
			"the reverse-index insert of bucket \"User\" in database \"app\" was not ordered here because its pair is held: a handoff is finishing. Run 'create bucket User in app { … }' again once that has ended: it is safe to repeat, and 'nodes' shows whether a copy the pair waits for is down"},
		{wire.WriteUnknown, "ring admin: create_bucket unknown outcome",
			"write_outcome unknown on a create_bucket: the node cannot tell whether the write it just made took effect. Send the same create again; it is safe to repeat, because every step is a state check followed by a write.",
			"the reverse-index insert of bucket \"User\" in database \"app\" has an unknown outcome. Retry 'create bucket User in app { … }': it is safe to repeat"},
		{wire.WriteUnknown, "ring admin: create_bucket that partly ran",
			"write_outcome unknown on a create_bucket whose second write was refused: the reverse-index document of the first write is already stored, so the create has changed something and never says not_applied. Send the same create again and it finishes.",
			"the declaration insert of bucket \"User\" in database \"app\" was not ordered here because its pair is held: a handoff is finishing. Run 'create bucket User in app { … }' again once that has ended: it is safe to repeat, and 'nodes' shows whether a copy the pair waits for is down"},
	} {
		b.refused(row.name, row.notes, transport.OpRingAdmin, ringFieldTable["admin"], request,
			wire.RingError{Code: hc.CodeUnavailable, Message: row.message, WriteOutcome: row.word}, "create bucket User in app")
	}
}
