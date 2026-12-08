package server

// A replica that does not apply what its owner shipped (replication dispatch
// 10, R8-E; review M-7).
//
// When a replica refuses an entry for a reason the owner did not share — a
// create of another incarnation of a bucket it holds (10a.6), or an entry the
// owner applied and this node cannot (10a.8) — it does not acknowledge it. It
// records the refusal durably, before it answers:
//
//	'v' ‖ source  →  {seq, database, bucket, incarnation, reason}
//
// under storage.NSReplication, and while the record stands it refuses a
// re-send of that sequence before logging it. The stream from that source is
// per sender and in order, so it stalls at the refused entry: nothing of the
// source's past it reaches this node, not after a re-send and not after a
// restart. There is at most one record per source. It settles when an entry
// of that source at or past its sequence applies here, or is skipped under a
// snapshot floor.

// divergenceRecord is the value of a 'v' record.
type divergenceRecord struct {
	Seq         uint64 `bson:"seq"`
	Database    string `bson:"database"`
	Bucket      string `bson:"bucket"`
	Incarnation uint64 `bson:"incarnation,omitempty"`
	Reason      string `bson:"reason"`
	// Created is the incarnation a refused create named (another_incarnation).
	Created uint64 `bson:"created,omitempty"`
}

// The sender's side of an another_incarnation stall, and its exit (owner
// ruling 53). A peer that refused a create of this node's stalls the stream at
// it. Once this node's own log carries a drop of the created incarnation,
// every entry of that bucket from the create up to the drop is the dropped
// incarnation's, and none of them is the peer's: the replay ships the peer
// none of them, and ships the drop. The peer's first applied entry past the
// create settles its record (settleDivergence), and the stream moves on for
// every bucket. Nothing is lost: the peer's copy is another incarnation, and a
// drop of the created one leaves it alone (R8-C).
//
// The note lives in memory. A sender that restarts ships the create again,
// the peer refuses it again (its record is durable), and the note is rebuilt
// from that refusal and this node's log.
