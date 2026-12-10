package main

import (
	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// stopVectors are the rows of a clean stop: the STOPPING refusal a node answers a write while it drains
// its copies. They come after every row the corpus
// already has, so no earlier request id moves.
func (b *ringBuilder) stopVectors(encID []byte) {
	prologue := wire.RingPrologue{Epoch: 4, StateSeq: 9, DeadlineMs: 5000}
	claim := hc.Op{BucketID: classBucketID, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID,
		Class: hc.OpClaim, Fields: []hc.FieldOp{{FieldID: 5}}, Count: 1}
	claimRequest := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: prologue, Op: claim}))
	b.refused("ring keyed: a claim on a node that is stopping", "STOPPING (0x2C, exit 8) is decided before the write takes effect, for every write kind (a claim here, and as well an insert, a push or an increment): the node drains its copies before it exits and wrote nothing. A driver sends the same request again under the same request id until its deadline; the retry is answered by the node after its restart, or by the slot's new owner, and an operation that was applied answers deduped.",
		transport.OpRingKeyed, nil, claimRequest, wire.RingError{Code: hc.CodeStopping,
			Message: hc.CodeStopping.Text(hc.CondNodeStopping, map[string]string{"node": "node-b", "ms": "8000"})}, "stopping", "same request id")
}
