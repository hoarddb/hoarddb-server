package server

// Replication is at-least-once: an acknowledgement that is lost in flight makes
// the sender re-send, and a sender that restarted starts its per-peer
// acknowledgement position at zero. A receiver therefore has to remember how far
// it has applied each source's stream, or it re-applies work it already holds.
//
// Re-applying is harmless for keyed stores (same key, same value) but destructive
// for FIFO and LIFO: a re-applied push appends a second element and a re-applied
// pop takes whatever is at the head now, which is not the element it originally
// took.
//
// The position is kept in memory and rebuilt at start from the node's own log
// and from checkpoints in the node's store (replication_positions.go). Nothing
// is written per replicated frame.

// replicationState is the layout of replication_state.bson, the file the
// previous build kept its positions in. Nothing writes it any more; it is
// decoded once, by importLegacyReplicationState.
type replicationState struct {
	AppliedFrom map[string]uint64 `bson:"applied_from"`
	// SeededThrough is, per source node and per bucket, the sequence of that
	// source's stream a snapshot pulled onto this node was taken at. It is
	// remembered for the same reason AppliedFrom is: a replica that forgot
	// what its snapshot already holds would replay the bucket's history over
	// it after a restart. Optional and additive — a state file
	// written before it existed reads as having no seeded positions.
	//
	// The inner key is "<database>/<bucket>" (seededStateKey). A file
	// written before placement by database holds bare bucket names there instead; those
	// import as legacy positions (importLegacyReplicationState).
	SeededThrough map[string]map[string]uint64 `bson:"seeded_through,omitempty"`
}

// seededStateKeySeparator joins the database and bucket of a persisted
// snapshot position's key. It is not migrateKey's NUL, because a BSON
// document key cannot contain one. Neither name can contain "/"
// (validateBucketName refuses it wherever a bucket is created — the catalog
// keys buckets the same way), so the key splits back unambiguously, and a
// bare bucket name — how a state file from before placement by database keyed a position
// — never contains one.
const seededStateKeySeparator = "/"
