package main

import (
	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Replies that carry durability: the member follows storage and is written only for a buffered
// database. The request members are ringFieldTable["admin"], which names durability.
var (
	adminDescribeDatabaseReplyFields = []string{"cmd", "name", "database_id", "rf", "storage", "durability", "copies_ready", "copies_total",
		"buckets[].name", "buckets[].bucket_id", "buckets[].state", "more", "cursor"}
)

// durabilityVectors are the rows of buffered durability on the admin wire: a buffered create and its reply,
// describe_database of a buffered database, and the refusal of a buffered create with more than
// one copy. They come after every row the corpus already has, so no earlier request id moves.
func (b *ringBuilder) durabilityVectors() {
	fields := ringFieldTable["admin"]
	one := int32(1)
	create := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "log", RF: &one, Durability: hc.DurabilityWordBuffered}))
	b.exchange("ring admin: create a buffered database", "create_database takes durability, durable or buffered. A buffered database keeps one copy and acknowledges a write before its log entry is fsynced, inside a window of at most one second. The reply names durability after storage. A durable create, or one that names no durability, is the document every earlier build sent. Needs cluster version 8.",
		transport.OpRingAdmin, fields, create, ringFieldTable["admin reply"], b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminCreateDatabase,
			DatabaseID: 2, RF: 1, Storage: wire.AdminStorageDisk, Durability: hc.DurabilityWordBuffered})))
	describe := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeDatabase, Database: "log"}))
	b.exchange("ring admin: describe a buffered database", "describe_database answers durability after storage only for a buffered database; a durable database leaves it out, so a driver reads an absent durability as durable.",
		transport.OpRingAdmin, fields, describe, adminDescribeDatabaseReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeDatabase,
			Name: "log", DatabaseID: 2, RF: 1, Storage: wire.AdminStorageDisk, Durability: hc.DurabilityWordBuffered, CopiesReady: 8192, CopiesTotal: 8192,
			Buckets: []wire.RingAdminListed{{Name: "Event", BucketID: classBucketID, State: "active"}}})))
	two := int32(2)
	tooMany := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "log", RF: &two, Durability: hc.DurabilityWordBuffered}))
	b.refused("ring admin: create a buffered database with two copies", "INVALID_ARGUMENT (0x04, exit 2): a buffered database keeps one copy in this release. The refusal comes before any replication-factor rule, so it is the answer on a cluster of any size. Nothing was created.",
		transport.OpRingAdmin, fields, tooMany, wire.RingError{Code: hc.CodeInvalidArgument, Message: hc.BufferedRFRefusal("log", 2)}, "keeps one copy", "Nothing was created")
}
