package main

import (
	"bytes"
	"slices"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// adminNodeReplyFields is every wire name a describe_node answer can carry, nested ones as paths: the
// members of the reply in the server's order, with the three that the driver learns as it moves to ring mode
// (key_id, cluster_identity, password_key). catch_up is added by adminNodeCatchUpReplyFields, so the rows
// written before it keep the list they were frozen with. The older row keeps the shorter literal too.
var adminNodeReplyFields = []string{"cmd", "node_id", "version", "uptime_ms", "member_state", "members", "voters", "epoch", "leader",
	"default_rf", "serving", "state_range", "refused_peers[]", "key_id", "cluster_identity", "cluster_version", "password_key",
	"host.cpus", "host.host_cpus", "host.load_1", "host.load_5", "host.load_15", "host.mem_used", "host.mem_total", "host.mem_source",
	"host.process_used", "host.process_limit"}

// adminNodeCatchUpReplyFields is adminNodeReplyFields with catch_up, which only a node that is behind
// writes, after password_key and before host, where the server writes it. The rows frozen before the
// member existed keep the list they were written with.
func adminNodeCatchUpReplyFields() []string {
	fields := slices.Clone(adminNodeReplyFields)
	at := slices.Index(fields, "host.cpus")
	return slices.Insert(fields, at, "catch_up.pairs_behind", "catch_up.held", "catch_up.seeding", "catch_up.checked")
}

// adminNodeCatchUpWaitReplyFields is adminNodeCatchUpReplyFields with the three top-level members
// a node that waits for a down member writes after catch_up and before host.
func adminNodeCatchUpWaitReplyFields() []string {
	fields := adminNodeCatchUpReplyFields()
	at := slices.Index(fields, "host.cpus")
	return slices.Insert(fields, at, "waiting", "waiting_for", "waiting_left_ms")
}

// adminNodeCatchUpWaitMembersReplyFields is adminNodeCatchUpWaitReplyFields with the top-level
// waiting_members array a node writes when its pairs wait for more than one down member.
func adminNodeCatchUpWaitMembersReplyFields() []string {
	fields := adminNodeCatchUpWaitReplyFields()
	at := slices.Index(fields, "host.cpus")
	return slices.Insert(fields, at, "waiting_members[].member", "waiting_members[].pairs", "waiting_members[].left_ms")
}

// describeHost is the host part a describe_node answer carries, built afresh so each row owns its own.
func describeHost() *wire.RingAdminHost {
	return &wire.RingAdminHost{CPUs: 4, HostCPUs: 8, Load: &wire.RingAdminLoad{One: 0.5, Five: 0.4, Fifteen: 0.3},
		MemUsed: 1 << 30, MemTotal: 8 << 30, MemSource: "host", Process: &wire.RingAdminProcess{Used: 256 << 20, Limit: 4 << 30}}
}

// adminDatabaseReplyFields is every wire name a describe_database answer can carry, with the progress pair.
var adminDatabaseReplyFields = []string{"cmd", "name", "database_id", "rf", "storage", "memory_bytes", "memory_cap_bytes", "copies_ready",
	"copies_total", "buckets[].name", "buckets[].bucket_id", "buckets[].state", "more", "cursor"}

// cutoverVectors are the rows the Go driver needs for the move to ring mode, on top of the ones already
// here: describe_node with the keys a cluster member reports (including the shape the released v1.1.1
// writes), describe_database of a database still copying (the progress pair, which a cluster node writes on every describe) and a create_user of a name that exists
// (the one ring refusal code no earlier row answers with). They come last, so no earlier request
// id moves.
func (b *ringBuilder) cutoverVectors() {
	fields := ringFieldTable["admin"]
	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	member := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 86400000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-a", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-4",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 4, PasswordKey: wire.PasswordKeyHeld, Host: describeHost()}
	b.exchange("ring admin: describe a cluster member", "describe_node on a member of a cluster also answers key_id (the key id join --key-id names) and cluster_identity after refused_peers, and password_key (held, fetching, none_yet or witness) after cluster_version, all before host. Each is left out when the server has none to say.",
		transport.OpRingAdmin, fields, describeNode, adminNodeReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: member})))
	released := &wire.RingAdminNode{NodeID: "node-a", Version: "1.1.1", UptimeMS: 86400000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-a", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-1", ClusterVersion: 1,
		PasswordKey: wire.PasswordKeyHeld, Host: describeHost()}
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

// catchUpDescribeVectors is describe_node on a member that is behind: the catch_up member the answer
// gained, in the one state no row carried. It is built after every other row, so no earlier request id
// moves.
func (b *ringBuilder) catchUpDescribeVectors() {
	fields := ringFieldTable["admin"]
	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	catchingUp := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 3600000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-b", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-4",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 4, PasswordKey: wire.PasswordKeyHeld, CatchUp: &hc.CatchUp{PairsBehind: 96, Held: 96, Seeding: 2, Checked: true}, Host: describeHost()}
	b.exchange("ring admin: describe a member that is catching up", "describe_node on a member that is behind also answers catch_up after password_key and before host: pairs_behind, how many of its copies are not yet proven current with their owners; held, how many pairs it owns are held until it has caught up; seeding, how many pairs are still being copied to it; and checked, whether it has looked since it started. All four are always written, so 0 and false are answers and not absences, and a driver reads checked false as counts that say nothing yet.",
		transport.OpRingAdmin, fields, describeNode, adminNodeCatchUpReplyFields(), b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: catchingUp})))
}

// waitDescribeVectors is describe_node on a member that waits for a down member: top-level waiting,
// waiting_for and waiting_left_ms are present only while waiting is above 0, and catch_up.held
// counts the waiting pairs too so an older reader never calls the node caught up. It is built after
// every other row, so no earlier request id moves.
func (b *ringBuilder) waitDescribeVectors() {
	fields := ringFieldTable["admin"]
	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	waiting := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 3600000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-b", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-4",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 4, PasswordKey: wire.PasswordKeyHeld,
		CatchUp: &hc.CatchUp{PairsBehind: 12, Held: 2000, Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000}, Host: describeHost()}
	b.exchange("ring admin: describe a member that waits for a down member", "describe_node on a member whose pairs wait for a down member answers top-level waiting, waiting_for and waiting_left_ms after catch_up and before host: waiting, how many pairs it owns wait for the down member; waiting_for, the member's id; and waiting_left_ms, how long the wait has left in milliseconds. The three are written only while waiting is above 0, so a node that waits for nobody leaves them out and the catching-up row keeps its bytes. catch_up.held includes the waiting pairs so a reader that skips the top-level members still sees them held.",
		transport.OpRingAdmin, fields, describeNode, adminNodeCatchUpWaitReplyFields(), b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: waiting})))

	waitingTwo := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 3600000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-b", DefaultRF: 2, Serving: wire.ServingOK, StateRange: "1-4",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 4, PasswordKey: wire.PasswordKeyHeld,
		CatchUp: &hc.CatchUp{PairsBehind: 12, Held: 2, Checked: true, Waiting: 2, WaitingFor: "n2", WaitingLeftMS: 300000,
			WaitingMembers: []hc.WaitingMember{{Member: "n2", Pairs: 1, LeftMS: 300000}, {Member: "n1", Pairs: 1, LeftMS: 600000}}}, Host: describeHost()}
	b.exchange("ring admin: describe a member that waits for two down members", "describe_node on a member whose pairs wait for more than one down member also answers the top-level waiting_members array after waiting_left_ms and before host: each waited member's id, its own pair count (pairs) and its time left (left_ms), sorted by the wait that ends first. waiting and waiting_for still name the total and the first member, and catch_up.held still includes every waiting pair.",
		transport.OpRingAdmin, fields, describeNode, adminNodeCatchUpWaitMembersReplyFields(), b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: waitingTwo})))
}
