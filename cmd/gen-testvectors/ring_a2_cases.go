package main

import (
	"bytes"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// classHeapField is the heapStore field of the heap-push row; the fixtures' other store fields are
// classHashField and classQueueField (ring_class_cases.go).
const classHeapField uint16 = 6

// a2Vectors are the rows the Go driver needs for the second stage of its move to ring mode, on top of the ones next
// already has: a join and a replace that carry key_id, and a push to a heapStore. They were appended after every row that existed then, so no earlier
// request id moves (rows added since follow them): the published rows and the rows on next keep theirs (TestPublishedRowsKeepTheirIdentity,
// TestRowsOnNextKeepTheirIdentity).
func (b *ringBuilder) a2Vectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	fields := ringFieldTable["admin"]
	line := func(cmd, text string) []byte {
		return b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: cmd, Membership: &wire.RingAdminMembership{Epoch: 2, StateSeq: 9, Result: text}}))
	}
	// The form a node prints at start-up: SHA256: and the 64 hex characters of the key (cluster.KeyID).
	keyID := hc.KeyID(bytes.Repeat([]byte{0x6b}, 32))
	join := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:4433", KeyID: keyID}))
	b.exchange("ring admin: join with a key id", "key_id is the node's own key id, the one its start-up line and describe_node print, and it follows witness: the leader refuses a join without it and names the fix. It is written only when set, so a join to a v1.1 server, which takes no key_id, carries none.",
		transport.OpRingAdmin, fields, join, ringMembershipReplyFields, line(wire.AdminJoin, "Added node-b as a member: joining, then active when it holds the slots it will own (epoch 2)"))
	replace := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433", AcceptLoss: true, KeyID: keyID}))
	b.exchange("ring admin: replace_node with a key id and accepting the loss", "key_id follows accept_loss; both are written only when set. The leader checks the key id against the node it replaces, so a different machine cannot take the identity unseen.",
		transport.OpRingAdmin, fields, replace, ringMembershipReplyFields, line(wire.AdminReplaceNode, "Replacing node-b@node-b.example:4433: joining, then active when it holds the 2731 pairs it owns (epoch 2). Run 'status seeding' on node-b to follow it"))

	copies := int32(1)
	position := hc.Position{Epoch: 4, Seq: 98300}
	heapPush := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000},
		Op: hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID, Class: hc.OpStoreVerb,
			Fields: []hc.FieldOp{{FieldID: classHeapField, Verb: hc.VerbPush, Value: b.must(wire.HeapPushArg(7, "job-1", ringDoc("Task", "send", "Tries", int32(0))))}}}}))
	b.exchange("ring store: push to a heapStore", "Verb 1 push to a heapStore takes {p: int64 priority, e: entry id, v: the element}: the entry id names the element for later reads and takes, and the lowest int64 is not a priority. The reply is the write acknowledgement.",
		transport.OpRingKeyed, nil, heapPush, ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{WriteOutcome: "applied", CopiesConfirmed: &copies, ServedBy: "node-a", Position: &position}))))
}
