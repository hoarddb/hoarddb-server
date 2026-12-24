package main

import (
	"bytes"
	"slices"

	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringAlterClusterReplyFields are the members of an alter_cluster reply. The request members cmd and set
// are in ringFieldTable["admin"]; set holds stale_reads only.
var ringAlterClusterReplyFields = []string{"cmd", "node_id", "state_seq", "settings[].key", "settings[].value", "settings[].was",
	"settings[].default", "settings[].source"}

// adminNodeStaleReadsReplyFields is adminNodeCatchUpReplyFields with stale_reads, which a node writes after
// catch_up and before host while the setting is on. The rows frozen before the member existed keep the list
// they were written with.
func adminNodeStaleReadsReplyFields() []string {
	fields := adminNodeCatchUpReplyFields()
	return slices.Insert(fields, slices.Index(fields, "host.cpus"), "stale_reads")
}

// alterClusterVectors are the rows of alter_cluster turning stale_reads on and off, describe_node
// once it is on, and the refusals a driver must tell apart. They come after every row the corpus already
// has, so no earlier request id moves.
func (b *ringBuilder) alterClusterVectors() {
	fields := ringFieldTable["admin"]
	on, off := true, false
	turnOn := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterCluster, StaleReads: &on}))
	b.exchange("ring admin: turn stale_reads on", "alter_cluster takes set, a document that holds stale_reads, a boolean, and nothing else. It commits the cluster setting and answers node_id, the node that answered, state_seq, the state it read the value from after the commit, and settings, one row per setting: key, value (in force now), was (before the statement), default and source (set when the value differs from the default, otherwise default). While stale_reads is on a ready copy answers every read by id, as local does for one read. Needs the cluster-manager role on every database. A driver sends it once: a resend after another operator's flip would undo it.",
		transport.OpRingAdmin, fields, turnOn, ringAlterClusterReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminAlterCluster,
			Settings: &wire.RingAdminSettings{NodeID: "node-a", StateSeq: 41, Rows: []wire.RingAdminSetting{{Key: "stale_reads", Value: true, Was: false, Default: false, Source: "set"}}}})))
	turnOff := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminAlterCluster, StaleReads: &off}))
	b.exchange("ring admin: turn stale_reads off", "The same statement with stale_reads false: the value is the default again, so source is default.",
		transport.OpRingAdmin, fields, turnOff, ringAlterClusterReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminAlterCluster,
			Settings: &wire.RingAdminSettings{NodeID: "node-a", StateSeq: 42, Rows: []wire.RingAdminSetting{{Key: "stale_reads", Value: false, Was: true, Default: false, Source: "default"}}}})))
	b.refused("ring admin: alter cluster without the cluster-manager role", "alter_cluster needs the cluster-manager role granted on every database; PERMISSION_DENIED names no node.",
		transport.OpRingAdmin, fields, turnOn, wire.RingError{Code: hc.CodePermissionDenied, Message: "this session cannot run that command: alter cluster changes settings every member runs on, " +
			"and is run by the cluster-manager role granted on every database (cluster-manager@*). Nothing was done. Ask an administrator to run 'grant role cluster-manager@* to <user>' if the user should run it"}, "cluster-manager@*")
	b.refused("ring admin: alter cluster from a view another flip overtook", "CONFLICT (0x1D, exit 8): the node proposes the value it sees as the one expected, and the setting moved first, so nothing was changed. The text is the state machine's.",
		transport.OpRingAdmin, fields, turnOn, wire.RingError{Code: hc.CodeConflict, Message: `setting "stale_reads" is true now, not the false this change was built on, so it was not applied. ` +
			"Read the setting again and run the change again if it is still wanted"}, "stale_reads", "not applied")
	b.refusal("ring admin refused: alter cluster of another setting", "alter_cluster sets stale_reads only; heartbeat_ms and the other committed settings are refused and keep their values.",
		transport.OpRingAdmin, "request", fields, ringDoc("cmd", wire.AdminAlterCluster, "set", bson.D{{Key: "heartbeat_ms", Value: int64(100)}}))
	b.refusal("ring admin refused: stale_reads as an int32", "stale_reads is a boolean.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminAlterCluster, "set", bson.D{{Key: "stale_reads", Value: int32(1)}}))
	b.refusal("ring admin refused: alter cluster with reset", "reset is not available yet.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminAlterCluster, "reset", bson.A{"stale_reads"}))
	b.refusal("ring admin refused: alter cluster with an empty set", "set names stale_reads.", transport.OpRingAdmin, "request", fields,
		ringDoc("cmd", wire.AdminAlterCluster, "set", bson.D{}))

	describeNode := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode}))
	stale := &wire.RingAdminNode{NodeID: "node-a", Version: "devel", UptimeMS: 3600000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 4, Leader: "node-b", DefaultRF: 3, Serving: wire.ServingOK, StateRange: "1-8",
		KeyID: hc.KeyID(bytes.Repeat([]byte{0x41}, 32)), ClusterIdentity: hc.KeyID(bytes.Repeat([]byte{0x7a}, 32)),
		ClusterVersion: 8, PasswordKey: wire.PasswordKeyHeld, StaleReads: true, Host: describeHost()}
	b.exchange("ring admin: describe a member while stale_reads is on", "describe_node writes stale_reads true after catch_up and before host while the cluster setting is on, and leaves it out while it is off, so a reply of an earlier build keeps its bytes.",
		transport.OpRingAdmin, fields, describeNode, adminNodeStaleReadsReplyFields(), b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: stale})))
}
