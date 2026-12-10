package wire

import (
	"context"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// This file is the codec and the server end of the two rolling-upgrade commands of RING_ADMIN:
// upgrade_status, which asks every member what it can run, and finalize,
// which moves the cluster version. The codec follows ringadmin.go: members in the stated order,
// none duplicated or extra, an optional member absent rather than written as its default. What
// the node does is not decided here: the server end authorizes the class once and calls UpgradeOps.

const (
	// AdminUpgradeStatus asks every member what it can run, now.
	AdminUpgradeStatus = "upgrade_status"
	// AdminFinalize moves the cluster version to the version it names.
	AdminFinalize = "finalize"
)

// The classes of the two commands. They are never on the wire: the handler gives them to its
// asks. 0xFC and 0xFD follow RingClassDescribeUser (0xFB), above the highest transport opcode.
const (
	// RingClassUpgradeStatus is an upgrade_status command: cluster-manager, unscoped.
	RingClassUpgradeStatus RingClass = 0xFC
	// RingClassFinalize is a finalize command: root only, unscoped.
	RingClassFinalize RingClass = 0xFD
)

const (
	// upgradeMaxRows is the most rows an upgrade_status reply carries.
	upgradeMaxRows = cluster.UpgradeStatusRows
	// upgradeMaxReason and upgradeMaxBuild bound a row's text, in bytes.
	upgradeMaxReason = 255
	upgradeMaxBuild  = 64
	// maxClusterVersion is the highest cluster version a command can name (a version is one byte).
	maxClusterVersion = 255
)

// upgradeClasses lists the two classes, for RingClasses.
func upgradeClasses() []RingClass { return []RingClass{RingClassUpgradeStatus, RingClassFinalize} }

// RingAdminUpgradeMember is one row of an upgrade_status reply. A member that did not answer has an
// empty Build and Min and Max of 0.
type RingAdminUpgradeMember struct {
	NodeID, Build string
	Min, Max      int32
	Ready         bool
	Reason        string
}

// RingAdminUpgrade is the reply of upgrade_status: not-ready rows first, at most 64.
type RingAdminUpgrade struct {
	// ClusterVersion is the committed version (1 to 255). NextVersion is the highest version a
	// member that answered can run when above ClusterVersion, 0 otherwise (omitted on the wire).
	// CommonVersion is the lowest version every member can run when every member answered, 0
	// otherwise (omitted on the wire).
	ClusterVersion, NextVersion, CommonVersion int32
	// Omitted is the rows left out of Members. Ready and Total count every member the report is
	// about, the omitted ones included: Total is len(Members)+Omitted and Ready is the members that
	// can run the next version (all rows when there is none above the cluster's).
	Omitted, Ready, Total int32
	Members               []RingAdminUpgradeMember
}

type adminFinalizeDoc struct {
	Cmd string `bson:"cmd"`
	To  int32  `bson:"to"`
}

type adminUpgradeMemberDoc struct {
	NodeID string `bson:"node_id"`
	Build  string `bson:"build"`
	Min    int32  `bson:"min"`
	Max    int32  `bson:"max"`
	Ready  bool   `bson:"ready"`
	Reason string `bson:"reason"`
}

type adminUpgradeReplyDoc struct {
	Cmd            string                  `bson:"cmd"`
	ClusterVersion int32                   `bson:"cluster_version"`
	NextVersion    int32                   `bson:"next_version,omitempty"`
	CommonVersion  int32                   `bson:"common_version,omitempty"`
	Omitted        int32                   `bson:"omitted"`
	Ready          int32                   `bson:"ready"`
	Total          int32                   `bson:"total"`
	Members        []adminUpgradeMemberDoc `bson:"members"`
}

// checkUpgradeRequest checks the members of the two requests.
func checkUpgradeRequest(req RingAdminRequest) error {
	if req.Cmd == AdminUpgradeStatus {
		return adminStray(req, "")
	}
	if err := adminStray(req, "to"); err != nil {
		return err
	}
	if req.To < 1 || req.To > maxClusterVersion {
		return ringRefusal("finalize: to is %d and a cluster version is 1 to %d. Send the version to finalize to, for example 'finalize to 8'; 'status upgrade' shows the highest every member can run", req.To, maxClusterVersion)
	}
	return nil
}

// checkUpgradeReply checks an upgrade_status reply; zeroRest says no other member is set.
func checkUpgradeReply(reply RingAdminReply, zeroRest bool) error {
	upgrade := reply.Upgrade
	if upgrade == nil || !zeroRest {
		return ringRefusal("an upgrade_status reply is cluster_version, next_version, common_version, omitted, ready, total and members, and nothing else")
	}
	switch {
	case upgrade.ClusterVersion < 1 || upgrade.ClusterVersion > maxClusterVersion:
		return ringRefusal("cluster_version is %d and a cluster version is 1 to %d", upgrade.ClusterVersion, maxClusterVersion)
	case upgrade.NextVersion != 0 && (upgrade.NextVersion <= upgrade.ClusterVersion || upgrade.NextVersion > maxClusterVersion):
		return ringRefusal("next_version is %d and it is above cluster_version %d, at most %d, or left out", upgrade.NextVersion, upgrade.ClusterVersion, maxClusterVersion)
	case upgrade.NextVersion != 0 && upgrade.CommonVersion != 0 && (upgrade.CommonVersion < upgrade.ClusterVersion || upgrade.CommonVersion > upgrade.NextVersion):
		return ringRefusal("common_version is %d and it is between cluster_version %d and next_version %d, or left out", upgrade.CommonVersion, upgrade.ClusterVersion, upgrade.NextVersion)
	case upgrade.NextVersion == 0 && upgrade.CommonVersion != 0 && upgrade.CommonVersion != upgrade.ClusterVersion:
		return ringRefusal("common_version is %d and, with no next_version, it is cluster_version %d or left out", upgrade.CommonVersion, upgrade.ClusterVersion)
	case upgrade.Omitted < 0:
		return ringRefusal("omitted is %d and it is 0 or more", upgrade.Omitted)
	case upgrade.Ready < 0 || upgrade.Ready > upgrade.Total:
		return ringRefusal("ready is %d and total is %d, and ready is 0 to total", upgrade.Ready, upgrade.Total)
	case int64(upgrade.Total) != int64(len(upgrade.Members))+int64(upgrade.Omitted):
		return ringRefusal("total is %d but the reply holds %d rows and omits %d, and total is the two added", upgrade.Total, len(upgrade.Members), upgrade.Omitted)
	case len(upgrade.Members) > upgradeMaxRows:
		return ringRefusal("an upgrade_status reply holds %d rows and at most %d. Send the not-ready members first and count the rest in omitted", len(upgrade.Members), upgradeMaxRows)
	}
	seen := make(map[string]bool, len(upgrade.Members))
	for _, member := range upgrade.Members {
		if err := checkMemberText(AdminUpgradeStatus, "node_id", member.NodeID); err != nil {
			return err
		}
		if seen[member.NodeID] {
			return ringRefusal("upgrade_status lists node %q twice, and each member is one row", member.NodeID)
		}
		seen[member.NodeID] = true
		if member.Min < 0 || member.Min > maxClusterVersion || member.Max < 0 || member.Max > maxClusterVersion {
			return ringRefusal("node %q has versions %d to %d and a version is 0 to %d", member.NodeID, member.Min, member.Max, maxClusterVersion)
		}
		if len(member.Build) > upgradeMaxBuild || !utf8.ValidString(member.Build) || strings.IndexFunc(member.Build, unicode.IsControl) >= 0 {
			return ringRefusal("node %q has a build of %d bytes and a build is up to %d bytes of printable UTF-8", member.NodeID, len(member.Build), upgradeMaxBuild)
		}
		if len(member.Reason) > upgradeMaxReason || !utf8.ValidString(member.Reason) || strings.IndexFunc(member.Reason, unicode.IsControl) >= 0 {
			return ringRefusal("node %q has a reason of %d bytes and a reason is up to %d bytes of printable UTF-8", member.NodeID, len(member.Reason), upgradeMaxReason)
		}
	}
	return nil
}

func upgradeReplyDocOf(upgrade *RingAdminUpgrade) adminUpgradeReplyDoc {
	members := make([]adminUpgradeMemberDoc, 0, len(upgrade.Members))
	for _, member := range upgrade.Members {
		members = append(members, adminUpgradeMemberDoc(member))
	}
	return adminUpgradeReplyDoc{Cmd: AdminUpgradeStatus, ClusterVersion: upgrade.ClusterVersion, NextVersion: upgrade.NextVersion,
		CommonVersion: upgrade.CommonVersion, Omitted: upgrade.Omitted, Ready: upgrade.Ready, Total: upgrade.Total, Members: members}
}

func unpackUpgradeRequest(cmd string, raw []byte) (RingAdminRequest, error) {
	if cmd == AdminFinalize {
		var doc adminFinalizeDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return RingAdminRequest{}, ringRefusal("a finalize request is a document with cmd, then to as an int32, and nothing else: %v", err)
		}
		return RingAdminRequest{Cmd: cmd, To: doc.To}, nil
	}
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		return RingAdminRequest{}, ringRefusal("an upgrade_status request is a document with cmd and nothing else: %v", err)
	}
	for _, member := range members {
		if key := member.Key(); key != "cmd" {
			return RingAdminRequest{}, ringRefusal("%s takes no member besides cmd, and this request also sets %s. Remove %s", cmd, key, key)
		}
	}
	return RingAdminRequest{Cmd: cmd}, nil
}

func unpackUpgradeReply(raw []byte) (RingAdminReply, error) {
	var doc adminUpgradeReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, ringRefusal("an upgrade_status reply is a document with cmd, cluster_version, next_version, common_version, omitted, ready, total and members, in that order: %v", err)
	}
	members := make([]RingAdminUpgradeMember, 0, len(doc.Members))
	for _, member := range doc.Members {
		members = append(members, RingAdminUpgradeMember(member))
	}
	return RingAdminReply{Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: doc.ClusterVersion, NextVersion: doc.NextVersion,
		CommonVersion: doc.CommonVersion, Omitted: doc.Omitted, Ready: doc.Ready, Total: doc.Total, Members: members}}, nil
}

// UpgradeOps is what the server end of upgrade_status and finalize calls once the session is
// authorized. A method returns a *cluster.Error, which the session sees unchanged, for a refusal it
// can explain; any other error becomes UNAVAILABLE carrying its text.
type UpgradeOps interface {
	// UpgradeStatus asks every member what it can run, now.
	UpgradeStatus(ctx context.Context) (cluster.UpgradeReport, error)
	// Finalize moves the cluster version to to, once every member can run it.
	Finalize(ctx context.Context, to uint8) (MembershipOutcome, error)
}

// ErrUpgradeDisabled is what NoUpgrade refuses with.
var ErrUpgradeDisabled error = &cluster.Error{Code: cluster.CodeInvalidArgument,
	Message: "'status upgrade' and 'finalize to <n>' are not available on this node: set cluster.enabled: true and restart it"}

// NoUpgrade is the UpgradeOps of a node that is not in a cluster: it refuses every call.
type NoUpgrade struct{}

// UpgradeStatus refuses with ErrUpgradeDisabled.
func (NoUpgrade) UpgradeStatus(context.Context) (cluster.UpgradeReport, error) {
	return cluster.UpgradeReport{}, ErrUpgradeDisabled
}

// Finalize refuses with ErrUpgradeDisabled.
func (NoUpgrade) Finalize(context.Context, uint8) (MembershipOutcome, error) {
	return MembershipOutcome{}, ErrUpgradeDisabled
}

// WithUpgrade supplies the node-side behaviour of upgrade_status and finalize. Without it a handler
// serves NoUpgrade.
func WithUpgrade(ops UpgradeOps) RingOption {
	return func(s *ringServer) {
		if ops != nil {
			s.upgrade = ops
		}
	}
}

// upgradeDenied is the PERMISSION_DENIED answer: one text per command, naming the role and no node.
func upgradeDenied(cmd string) error {
	if cmd == AdminFinalize {
		return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot finalize the cluster: finalize needs the root role granted on all databases (root@*). " +
			"Nothing was done. Ask an administrator to run 'grant role root@* to <user>' (a grant on one database is not enough) if the user should run it"}
	}
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot read the upgrade status: it needs the cluster-manager role granted on all databases (cluster-manager@*). " +
		"Nothing was done. Ask an administrator to run 'grant role cluster-manager@* to <user>' (a grant on one database is not enough) if the user should read it"}
}

// serveUpgrade authorizes the command's class once, with no database, before it looks at anything
// else, then calls the UpgradeOps.
func (s *ringServer) serveUpgrade(ctx context.Context, req RingAdminRequest) (RingAdminReply, error) {
	class := RingClassUpgradeStatus
	if req.Cmd == AdminFinalize {
		class = RingClassFinalize
	}
	if err := s.authz.Authorize(ctx, RingAccess{Class: class}); err != nil {
		return RingAdminReply{}, upgradeDenied(req.Cmd)
	}
	if req.Cmd == AdminFinalize {
		outcome, err := s.upgrade.Finalize(ctx, uint8(req.To))
		if err != nil {
			return RingAdminReply{}, err
		}
		return RingAdminReply{Cmd: req.Cmd, Membership: &RingAdminMembership{Epoch: outcome.Epoch, StateSeq: outcome.StateSeq, Result: outcome.Result}}, nil
	}
	report, err := s.upgrade.UpgradeStatus(ctx)
	if err != nil {
		return RingAdminReply{}, err
	}
	members := make([]RingAdminUpgradeMember, 0, len(report.Rows))
	for _, row := range report.Rows {
		members = append(members, RingAdminUpgradeMember{NodeID: row.ID, Build: row.Build, Min: int32(row.Min), Max: int32(row.Max), Ready: row.Ready, Reason: row.Reason})
	}
	return RingAdminReply{Cmd: req.Cmd, Upgrade: &RingAdminUpgrade{ClusterVersion: int32(report.ClusterVersion), NextVersion: int32(report.Next),
		CommonVersion: int32(report.Common), Omitted: int32(report.Omitted), Ready: int32(report.Ready), Total: int32(report.Total), Members: slices.Clip(members)}}, nil
}
