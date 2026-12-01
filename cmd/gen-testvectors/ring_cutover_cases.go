package main

import (
	"bytes"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// adminNodeReplyFields is every wire name a describe_node answer can carry, nested ones as paths: the
// members of the reply in the server's order, with the three that the cut-over release's driver learns
// (key_id, cluster_identity, password_key). The older row keeps the shorter literal it was frozen with.
var adminNodeReplyFields = []string{"cmd", "node_id", "version", "uptime_ms", "member_state", "members", "voters", "epoch", "leader",
	"default_rf", "serving", "state_range", "refused_peers[]", "key_id", "cluster_identity", "cluster_version", "password_key",
	"host.cpus", "host.host_cpus", "host.load_1", "host.load_5", "host.load_15", "host.mem_used", "host.mem_total", "host.mem_source",
	"host.process_used", "host.process_limit"}

// adminDatabaseReplyFields is every wire name a describe_database answer can carry, with the progress pair.
var adminDatabaseReplyFields = []string{"cmd", "name", "database_id", "rf", "storage", "memory_bytes", "memory_cap_bytes", "copies_ready",
	"copies_total", "buckets[].name", "buckets[].bucket_id", "buckets[].state", "more", "cursor"}

// cutoverVectors are the rows the Go driver's gaps of the CLI cut-over need on top of the ones already
// here: describe_node with the keys a cluster member reports (A3, including the shape the released v1.1.1
// writes), describe_database of a database still copying (A2: the progress pair, which a cluster node writes on every describe) and a create_user of a name that exists
// (A1: the one ring refusal code no earlier row answers with). They come last, so no earlier request
// id moves.
func (b *ringBuilder) cutoverVectors() {
	fields := ringFieldTable["admin"]
	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	host := func() *wire.RingAdminHost {
		return &wire.RingAdminHost{CPUs: 4, HostCPUs: 8, Load: &wire.RingAdminLoad{One: 0.5, Five: 0.4, Fifteen: 0.3},
			MemUsed: 1 << 30, MemTotal: 8 << 30, MemSource: "host", Process: &wire.RingAdminProcess{Used: 256 << 20, Limit: 4 << 30}}
	}
	member := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 86400000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-a", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-4",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 4, PasswordKey: wire.PasswordKeyHeld, Host: host()}
	b.exchange("ring admin: describe a cluster member", "describe_node on a member of a cluster also answers key_id (the key id join --key-id names) and cluster_identity after refused_peers, and password_key (held, fetching, none_yet or witness) after cluster_version, all before host. Each is left out when the server has none to say.",
		transport.OpRingAdmin, fields, describeNode, adminNodeReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: member})))
	released := &wire.RingAdminNode{NodeID: "node-a", Version: "1.1.1", UptimeMS: 86400000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-a", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-1", ClusterVersion: 1,
		PasswordKey: wire.PasswordKeyHeld, Host: host()}
	b.exchange("ring admin: describe a cluster member of v1.1.1", "The released v1.1.1 server answers password_key on a cluster member and neither key_id nor cluster_identity, so a driver decodes the three as independent optional members.",
		transport.OpRingAdmin, fields, describeNode, adminNodeReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: released})))

	describeDatabase := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeDatabase, Database: "app"}))
	b.exchange("ring admin: describe a database that is still copying", "On a node in a cluster, every describe_database answers the progress pair after storage (and after memory_bytes and memory_cap_bytes, which only a memory database carries): copies_total, the slot copies the factor asks for, and copies_ready, those already seeded; the two are equal once nothing is being copied. This row is a database still copying with none ready, so copies_ready is left out and copies_total is written alone. A node that is not in a cluster answers neither.",
		transport.OpRingAdmin, fields, describeDatabase, adminDatabaseReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeDatabase,
			Name: "app", DatabaseID: 1, RF: 3, Storage: wire.AdminStorageDisk, CopiesTotal: 8192 * 3,
			Buckets: []wire.RingAdminListed{{Name: "User", BucketID: classBucketID, State: "active"}}})))

	reader := []wire.RingUserGrant{{Role: "reader", DB: "app"}}
	create := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateUser,
		User: &wire.RingUserRequest{Name: "ada", ExpectDropSeq: 3, Roles: &reader, Credential: ringCredential(1)}}))
	b.refused("ring admin: create_user of a name that exists", "A create of a name that is already an account is USER_EXISTS (exit 2: a retry is refused the same way), never an overwrite, and names the command that shows the account. A retry of a create under the same request id is not this refusal: the server answers it from its memory of the id.",
		transport.OpRingAdmin, fields, create, wire.RingError{Code: hc.CodeUserExists, Message: hc.CodeUserExists.Text(hc.CondUserExists, map[string]string{"user": "ada"})},
		"already exists")
}
