package main

import (
	"bytes"

	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// dumpSnapshotID is the session id every dump row carries, so a driver's test can compare the bytes.
var dumpSnapshotID = [16]byte{0x9f, 0x2c, 0x51, 0xe0, 0x07, 0xbd, 0x4a, 0x88, 0xb1, 0x36, 0x0d, 0x74, 0xca, 0x15, 0xee, 0x63}

// dumpClosedMessage is the server's text for a snapshot that dump_close ended.
const dumpClosedMessage = "dump snapshot 9f2c51e0 is no longer held by node node-b: it was closed. Nothing was read. Run the dump again."

// dumpVectors are the rows of an online dump: the three session commands, the snapshot option on each
// read that takes it, and the refusals a driver must tell apart. They come after every row the corpus
// already has, so no earlier request id moves.
func (b *ringBuilder) dumpVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	b.dumpAdminVectors()
	b.dumpListVectors(stamp, encID)
	b.dumpKeyedVectors(stamp, encID)
}

func (b *ringBuilder) dumpAdminVectors() {
	fields, id := ringFieldTable["admin"], dumpSnapshotID[:]
	openReplyFields := []string{"cmd", "snapshot", "snapshot_epoch", "nodes", "expires_ms", "idle_ms"}
	openReply := b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDumpOpen, Snapshot: id, SnapshotEpoch: 4, Nodes: 3, ExpiresMs: 3600000, IdleMs: 60000}))
	b.exchange("ring admin: open a dump snapshot of every database", "dump_open pins one snapshot on every ranked data member that is not down. Without databases it covers every database the session can read. snapshot is the 16-byte id (binary subtype 0) the reads, dump_keepalive and dump_close name; nodes is how many members hold it; expires_ms is the time left until its maximum age; idle_ms is how long it lives without a call, so a client sends a keepalive every idle_ms / 3. Each node's snapshot is of its own moment. A driver sends it once: a resend would open a second session.",
		transport.OpRingAdmin, fields, b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDumpOpen})), openReplyFields, openReply)
	b.exchange("ring admin: open a dump snapshot of two databases", "databases is an array of 1 to 256 names, none twice; a read of any other database through the snapshot is refused INVALID_ARGUMENT.",
		transport.OpRingAdmin, fields, b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"app", "billing"}})), openReplyFields, openReply)
	keepalive := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDumpKeepalive, Snapshot: id}))
	b.exchange("ring admin: keep a dump snapshot alive", "dump_keepalive resets the idle time on every member that holds the snapshot and answers nodes and expires_ms. It does not move the maximum age.",
		transport.OpRingAdmin, fields, keepalive, []string{"cmd", "nodes", "expires_ms"}, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDumpKeepalive, Nodes: 3, ExpiresMs: 3540000})))
	b.exchange("ring admin: close a dump snapshot", "dump_close ends the snapshot on every member and answers how many held it; 0 is a snapshot that had ended already, so a repeat is harmless.",
		transport.OpRingAdmin, fields, b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDumpClose, Snapshot: id})), []string{"cmd", "nodes"}, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDumpClose, Nodes: 3})))
	b.refused("ring admin: keepalive of a dump snapshot that ended", "SNAPSHOT_ENDED (0x2D, exit 2): one member no longer holds the snapshot, so the dump cannot finish. Never retried: a new dump opens a new snapshot.",
		transport.OpRingAdmin, fields, keepalive, wire.RingError{Code: hc.CodeSnapshotEnded, Message: dumpClosedMessage}, "9f2c51e0", "Run the dump again")
	b.refusal("ring admin refused: dump_open with no database", "Leave databases out for every database; an empty array is refused.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminDumpOpen, "databases", bson.A{}))
	b.refusal("ring admin refused: dump_open names a database twice", "Each name once.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminDumpOpen, "databases", bson.A{"app", "app"}))
	b.refusal("ring admin refused: dump_keepalive with a short snapshot", "A session id is 16 bytes.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminDumpKeepalive, "snapshot", id[:15]))
}

func (b *ringBuilder) dumpListVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	fields, id := ringFieldTable["list"], dumpSnapshotID[:]
	entries := hc.AppendEntry(nil, hc.ListEntry{Slot: 5737, EncID: encID, Body: ringDoc("_id_", "ada", "Name", "Ada")})
	list := b.must(wire.EncodeRingList(wire.RingListRequest{Database: "app", Bucket: "User", Options: wire.RingReadOptions{Snapshot: dumpSnapshotID}}))
	b.exchange("ring list: a page through a dump snapshot", "snapshot, the 16-byte id dump_open answered (binary subtype 0), is the last member. Every page then reads each node's snapshot instead of the current data.",
		transport.OpRingList, fields, list, ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{Entries: entries}))))
	b.refused("ring list: a dump snapshot that ended", "SNAPSHOT_ENDED (0x2D, exit 2): nothing was read. Never retried, and never answered from the current data.",
		transport.OpRingList, fields, list, wire.RingError{Code: hc.CodeSnapshotEnded, Message: dumpClosedMessage}, "9f2c51e0", "Nothing was read")
	b.refused("ring list: a bucket the dump snapshot lacks", "NOT_FOUND: the bucket was created, or dropped and created again, after the snapshot was taken. The snapshot stays open and the other buckets can still be read.",
		transport.OpRingList, fields, list, wire.RingError{Code: hc.CodeNotFound, Message: `bucket "User" of database "app" is not in dump snapshot 9f2c51e0: it was created, or dropped and created again, after the snapshot was taken. Nothing was read. Start a new dump to include it.`}, "User", "not in dump snapshot")
	b.refusal("ring list refused: a short snapshot", "A session id is 16 bytes.", transport.OpRingList, "request", fields,
		ringDoc("database", "app", "bucket", "User", "snapshot", id[:15]))
	b.refusal("ring list refused: an all-zero snapshot", "No dump_open answers it; leave snapshot out for a plain read.", transport.OpRingList, "request", fields,
		ringDoc("database", "app", "bucket", "User", "snapshot", make([]byte, 16)))
	b.refusal("ring list refused: snapshot with local", "A snapshot is held by each slot's owner only, so it cannot go with local or expand.", transport.OpRingList, "request", fields,
		ringDoc("database", "app", "bucket", "User", "local", true, "snapshot", id))
}

func (b *ringBuilder) dumpKeyedVectors(stamp func(wire.RingReply) wire.RingReply, encID []byte) {
	found, count := true, int64(2)
	body := ringDoc("_id_", "ada", "Name", "Ada")
	keyed := func(class byte, change func(*wire.RingRead)) []byte {
		read := wire.RingRead{Class: class, BucketID: 0x1f4a2c9b7de30015, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID, Options: wire.RingReadOptions{Snapshot: dumpSnapshotID}}
		change(&read)
		return b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: wire.RingPrologue{Epoch: 4, StateSeq: 9}, Read: &read}))
	}
	get := keyed(wire.RingClassGet, func(*wire.RingRead) {})
	b.exchange("ring keyed: a get through a dump snapshot (0x81 trailer)", "The options trailer carries snapshot after local and expand, and never with either.",
		transport.OpRingKeyed, nil, get, ringReplyFields, b.must(wire.EncodeRingReply(stamp(wire.RingReply{Found: &found, Elements: [][]byte{body}}))))
	b.exchange("ring keyed: a get_fields through a dump snapshot (0x89 trailer)", "As the get.",
		transport.OpRingKeyed, nil, keyed(wire.RingClassGetFields, func(read *wire.RingRead) { read.Fields = []string{"Name"} }), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{Found: &found, Elements: [][]byte{body}}))))
	b.exchange("ring keyed: a store list through a dump snapshot (0x83 trailer)", "Every page of the element list names the same snapshot.",
		transport.OpRingKeyed, nil, keyed(wire.RingClassStoreList, func(read *wire.RingRead) { read.FieldID, read.Limit = 4, 2 }), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{Found: &found, Elements: [][]byte{{5, 0, 0, 0, 0}}, Keys: []string{"ada"}}))))
	b.exchange("ring keyed: a store count through a dump snapshot (0x84 trailer)", "Class 0x84 takes the trailer for snapshot only: a count has no local and no expand.",
		transport.OpRingKeyed, nil, keyed(wire.RingClassStoreCount, func(read *wire.RingRead) { read.FieldID = 4 }), ringReplyFields,
		b.must(wire.EncodeRingReply(stamp(wire.RingReply{Found: &found, Count: &count}))))
	b.refused("ring keyed: a dump snapshot that ended", "SNAPSHOT_ENDED (0x2D, exit 2) on a keyed read: never retried and never answered as a miss.",
		transport.OpRingKeyed, nil, get, wire.RingError{Code: hc.CodeSnapshotEnded, Message: dumpClosedMessage}, "9f2c51e0", "Nothing was read")
	peek := b.must(wire.EncodeRingKeyed(wire.RingKeyedRequest{Prologue: wire.RingPrologue{Epoch: 4, StateSeq: 9},
		Read: &wire.RingRead{Class: wire.RingClassPeek, BucketID: 0x1f4a2c9b7de30015, DeclVersion: 1, SchemaVersionSeen: 1, EncID: encID, FieldID: 4, Limit: 1}}))
	trailer := ringDoc("snapshot", dumpSnapshotID[:])
	b.refusal("ring keyed refused: a peek through a dump snapshot", "Only get (0x81), store list (0x83), store count (0x84) and get_fields (0x89) read through a snapshot.", transport.OpRingKeyed, "request", nil,
		bytes.Join([][]byte{peek, {byte(len(trailer) >> 8), byte(len(trailer))}, trailer}, nil))
}
