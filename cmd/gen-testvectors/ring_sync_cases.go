package main

import (
	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringAlterDurabilityReplyFields are the members of an alter_database reply that made a database durable:
// the raise's members and, after them, durability and synced_nodes. The request members database and
// durability are in ringFieldTable["admin"].
var ringAlterDurabilityReplyFields = []string{"cmd", "database_id", "rf", "was_rf", "copies_ready", "copies_total", "durability", "synced_nodes"}

// ringSyncReplyFields are the members of a sync_database reply.
var ringSyncReplyFields = []string{"cmd", "database_id", "synced_nodes"}

// syncVectors are the rows of D2: an alter to durable and its reply, sync_database and its reply, and the two
// refusals a driver must tell apart (a member that did not confirm, and a database that is already buffered
// asked to become buffered). They come after every row the corpus already has, so no earlier request id moves.
func (b *ringBuilder) syncVectors() {
	fields := ringFieldTable["admin"]
	alter := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterDatabase, Database: "log", Durability: hc.DurabilityWordDurable}))
	b.exchange("ring admin: make a buffered database durable", "alter_database takes exactly one of rf and durability. durability accepts only durable: the database was created buffered, and this commits the change and then waits until every member's log is on disk, so every write answered while it was buffered is durable and every later one is durable before it is answered. The reply is the committed row with durability \"durable\" and synced_nodes, the members that confirmed. An alter of a database that is already durable commits nothing and still confirms, so a repeat after an UNAVAILABLE finishes the confirmation. Needs write access to the database and cluster version 8.",
		transport.OpRingAdmin, fields, alter, ringAlterDurabilityReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminAlterDatabase,
			DatabaseID: 2, RF: 1, WasRF: 1, CopiesReady: 8192, CopiesTotal: 8192, Durability: hc.DurabilityWordDurable, SyncedNodes: 3})))
	sync := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminSyncDatabase, Database: "load"}))
	b.exchange("ring admin: sync a database", "sync_database takes database. On success every write acknowledged to the database before the request was sent is on disk on every member: the log is shared, so each member makes its whole log durable, one fsync per member however many databases it holds. The reply is database_id and synced_nodes. It is accepted on a durable database. Needs write access to the database and cluster version 8.",
		transport.OpRingAdmin, fields, sync, ringSyncReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminSyncDatabase, DatabaseID: 3, SyncedNodes: 3})))
	b.refused("ring admin: sync a database a member did not confirm", "UNAVAILABLE (0x06, exit 8): a member did not confirm within 30 s that its log is on disk, so writes acknowledged to the database on it are not confirmed durable. Nothing was lost by asking; run it again once the member is up.",
		transport.OpRingAdmin, fields, sync, wire.RingError{Code: hc.CodeUnavailable, Message: hc.SyncUnconfirmedRefusal("load", "node-b", 30, "no answer in time")}, "node-b did not confirm", "Nothing was lost by asking")
	buffered := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterDatabase, Database: "log", Durability: hc.DurabilityWordBuffered}))
	b.refused("ring admin: make a durable database buffered", "INVALID_ARGUMENT (0x04, exit 2): an alter only makes a buffered database durable; a durable database cannot become buffered. Nothing was changed.",
		transport.OpRingAdmin, fields, buffered, wire.RingError{Code: hc.CodeInvalidArgument, Message: hc.MakeBufferedRefusal("log")}, "is not supported in this release", "Nothing was changed")
}
