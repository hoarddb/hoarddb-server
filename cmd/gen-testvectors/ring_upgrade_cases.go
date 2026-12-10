package main

import (
	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The members of an upgrade_status reply. The request members cmd and to are in
// ringFieldTable["admin"].
var (
	ringUpgradeStatusReplyFields = []string{"cmd", "cluster_version", "next_version", "common_version", "omitted", "ready", "total",
		"members[].node_id", "members[].build", "members[].min", "members[].max", "members[].ready", "members[].reason"}
)

// upgradeVectors are upgrade_status and finalize: the report of what every member can run, the
// finalize that moves the cluster version and the refusals a driver must tell apart. Added last so
// no earlier vector's request id moves.
func (b *ringBuilder) upgradeVectors() {
	status := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminUpgradeStatus}))
	b.exchange("ring admin: upgrade status", "upgrade_status takes no member besides cmd and asks every member of the cluster what it can run, now. The reply is cluster_version, next_version (the highest version a member that answered can run, left out when it is not above cluster_version), common_version (the lowest version every member can run, left out unless every member answered), omitted (rows left out of members), ready and total (the members that can run next_version, and all members, the omitted ones included) and members, at most 64, the not-ready rows first. A member that did not answer has an empty build and min and max of 0, and says why in reason. Every row member is always written.",
		transport.OpRingAdmin, ringFieldTable["admin"], status, ringUpgradeStatusReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminUpgradeStatus, Upgrade: &wire.RingAdminUpgrade{
			ClusterVersion: 7, NextVersion: 8, Ready: 2, Total: 4, Members: []wire.RingAdminUpgradeMember{
				{NodeID: "node-c", Build: "1.3.4", Min: 7, Max: 7, Reason: "runs versions up to 7"},
				{NodeID: "node-d", Reason: "did not answer (connection refused)"},
				{NodeID: "node-a", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
				{NodeID: "node-b", Build: "1.4.0", Min: 7, Max: 8, Ready: true}}}})))
	b.exchange("ring admin: upgrade status with a version every member can run", "common_version is written when every member answered and its lowest top version is above the cluster version: here node-a can run 9 and the others 8, so next_version is 9 and 8 is what a finalize can reach now. omitted counts the rows left out of a cluster of more than 64 members.",
		transport.OpRingAdmin, ringFieldTable["admin"], status, ringUpgradeStatusReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminUpgradeStatus, Upgrade: &wire.RingAdminUpgrade{
			ClusterVersion: 7, NextVersion: 9, CommonVersion: 8, Ready: 1, Total: 3, Members: []wire.RingAdminUpgradeMember{
				{NodeID: "node-b", Build: "1.4.0", Min: 7, Max: 8, Reason: "runs versions up to 8"},
				{NodeID: "node-c", Build: "1.4.0", Min: 7, Max: 8, Reason: "runs versions up to 8"},
				{NodeID: "node-a", Build: "1.5.0", Min: 7, Max: 9, Ready: true}}}})))
	finalize := b.must(wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminFinalize, To: 8}))
	b.exchange("ring admin: finalize", "finalize takes to, the cluster version to move to (an int32, 1 to 255, required), and moves the cluster there once every member can run it. It cannot be undone and needs the root role. The reply is the membership reply: epoch and state_seq of the commit and one line to print. A finalize that is repeated after it committed is refused with the text of 'the cluster already runs version 8'.",
		transport.OpRingAdmin, ringFieldTable["admin"], finalize, ringMembershipReplyFields, b.must(wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminFinalize, Membership: &wire.RingAdminMembership{
			Epoch: 2, StateSeq: 40, Result: "the cluster now runs version 8. Features of version 8 are on, and a member on a build that cannot run it is refused by every other member."}})))

	members := []hc.Member{{ID: "node-a", Incarnation: 1}, {ID: "node-b", Incarnation: 1}}
	state := hc.ClusterState{ClusterVersion: 7, Members: members}
	_, notReady := hc.PlanFinalize(state, []hc.MemberReadiness{
		{ID: "node-a", Answered: true, Build: "1.4.0", Range: hc.StateRange{Min: 7, Max: 8, Writes: 7}},
		{ID: "node-b", Answered: true, Build: "1.3.4", Range: hc.StateRange{Min: 7, Max: 7, Writes: 7}}}, 8)
	b.refused("ring admin: finalize while a member cannot run the version", "CLUSTER_MISMATCH (0x1E, exit 8): a member answered with a range that does not hold the target. The text names the member, its build and its versions, and the upgrade to run. Nothing was committed.",
		transport.OpRingAdmin, ringFieldTable["admin"], finalize, b.mustRefusal(wire.RingError{Code: hc.CodeClusterMismatch}, notReady), "node-b", "finalize to 8")
	_, silent := hc.PlanFinalize(state, []hc.MemberReadiness{
		{ID: "node-a", Answered: true, Build: "1.4.0", Range: hc.StateRange{Min: 7, Max: 8, Writes: 7}},
		{ID: "node-b", Cause: "connection refused"}}, 8)
	b.refused("ring admin: finalize while a member does not answer", "UNAVAILABLE (0x06, exit 8): a member that did not answer blocks a finalize, because the cluster cannot tell whether it can run the version. The text names the member and 'replace-node' for one that is gone for good. Nothing was committed.",
		transport.OpRingAdmin, ringFieldTable["admin"], finalize, b.mustRefusal(wire.RingError{Code: hc.CodeUnavailable}, silent), "node-b", "replace-node")
	b.refused("ring admin: finalize to the version the cluster runs", "CONFLICT (0x1D, exit 8): the cluster already runs the version, so there is nothing to finalize.",
		transport.OpRingAdmin, ringFieldTable["admin"], finalize, wire.RingError{Code: hc.CodeConflict, Message: "the cluster already runs version 8; nothing to finalize. 'status upgrade' shows what each member can run."}, "nothing to finalize")
	b.refused("ring admin: finalize without the root role", "finalize needs the root role granted on every database, which cluster-manager does not satisfy; PERMISSION_DENIED names no node.",
		transport.OpRingAdmin, ringFieldTable["admin"], finalize, wire.RingError{Code: hc.CodePermissionDenied, Message: "this session cannot finalize the cluster: finalize needs the root role granted on all databases (root@*). Nothing was done. Ask an administrator to run 'grant role root@* to <user>' (a grant on one database is not enough) if the user should run it"}, "root")
	b.refused("ring admin: upgrade status without the cluster-manager role", "upgrade_status needs the cluster-manager role granted on every database; PERMISSION_DENIED names no node.",
		transport.OpRingAdmin, ringFieldTable["admin"], status, wire.RingError{Code: hc.CodePermissionDenied, Message: "this session cannot read the upgrade status: it needs the cluster-manager role granted on all databases (cluster-manager@*). Nothing was done. Ask an administrator to run 'grant role cluster-manager@* to <user>' (a grant on one database is not enough) if the user should read it"}, "cluster-manager")
	b.refusal("ring admin refused: a finalize without its target", "to is required.", transport.OpRingAdmin, "request", ringFieldTable["admin"], ringDoc("cmd", wire.AdminFinalize))
	b.refusal("ring admin refused: a finalize to 0", "to is 1 to 255.", transport.OpRingAdmin, "request", ringFieldTable["admin"], ringDoc("cmd", wire.AdminFinalize, "to", int32(0)))
	b.refusal("ring admin refused: a finalize to 256", "to is 1 to 255.", transport.OpRingAdmin, "request", ringFieldTable["admin"], ringDoc("cmd", wire.AdminFinalize, "to", int32(256)))
	b.refusal("ring admin refused: a finalize target as int64", "to is an int32.", transport.OpRingAdmin, "request", ringFieldTable["admin"], ringDoc("cmd", wire.AdminFinalize, "to", int64(8)))
	b.refusal("ring admin refused: an upgrade status with a target", "upgrade_status takes no member besides cmd.", transport.OpRingAdmin, "request", ringFieldTable["admin"], ringDoc("cmd", wire.AdminUpgradeStatus, "to", int32(8)))
	b.refusal("ring admin reply refused: a next version that is not above the cluster version", "next_version is left out unless it is above cluster_version.", transport.OpRingAdmin, "reply", ringUpgradeStatusReplyFields,
		ringDoc("cmd", wire.AdminUpgradeStatus, "cluster_version", int32(7), "next_version", int32(7), "omitted", int32(0), "ready", int32(0), "total", int32(0), "members", bson.A{}))
}

// mustRefusal is want carrying the text of err, the *cluster.Error a planner returned.
func (b *ringBuilder) mustRefusal(want wire.RingError, err error) wire.RingError {
	refusal, ok := err.(*hc.Error)
	if !ok || refusal.Code != want.Code {
		b.fail("a planner refusal that is not the expected one: %v", err)
		return want
	}
	want.Message = refusal.Message
	return want
}
