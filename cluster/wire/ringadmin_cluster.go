package wire

import (
	"context"
	"fmt"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// This file is the narrow alter_cluster of RING_ADMIN (BUG-0951): it sets the one boolean cluster setting
// stale_reads and answers the value after the commit. The request is {cmd, set}, the reply {cmd, node_id,
// state_seq, settings: [{key, value, was, default, source}]}, so more settings add keys and rows and
// change nothing already there. The other seven settings and the reset form are refused here, each naming the statement
// that works.

// AdminAlterCluster sets a committed cluster setting; stale_reads is the only one it changes.
const AdminAlterCluster = "alter_cluster"

// RingClassAlterCluster is an alter_cluster command: cluster-manager on every database, unscoped. It is
// never on the wire: the handler gives it to its ask. 0xFE follows RingClassFinalize (0xFD) and leaves
// 0xFF as the last one-byte class.
const RingClassAlterCluster RingClass = 0xFE

// settingStaleReads is the one key alter_cluster sets.
const settingStaleReads = "stale_reads"

// alterClusterFix is the statement every alter_cluster refusal of a request names.
const alterClusterFix = "Run 'alter cluster { stale_reads: on }' or 'alter cluster { stale_reads: off }'"

// clusterClasses lists the class, for RingClasses.
func clusterClasses() []RingClass { return []RingClass{RingClassAlterCluster} }

// RingAdminSettings is the reply of alter_cluster: the node that answered, the state it read the
// values from after the commit, and one row per setting the reply covers (stale_reads only).
type RingAdminSettings struct {
	NodeID   string
	StateSeq int64
	Rows     []RingAdminSetting
}

// RingAdminSetting is one row of an alter_cluster reply. Value is read after the commit, Was before it;
// Source is "set" when Value differs from Default, otherwise "default".
type RingAdminSetting struct {
	Key                 string
	Value, Was, Default bool
	Source              string
}

// The values of RingAdminSetting.Source.
const (
	settingSourceSet     = "set"
	settingSourceDefault = "default"
)

type adminAlterClusterDoc struct {
	Cmd string             `bson:"cmd"`
	Set adminClusterSetDoc `bson:"set"`
}

type adminClusterSetDoc struct {
	StaleReads bool `bson:"stale_reads"`
}

type adminClusterReplyDoc struct {
	Cmd      string                `bson:"cmd"`
	NodeID   string                `bson:"node_id"`
	StateSeq int64                 `bson:"state_seq"`
	Settings []adminSettingsRowDoc `bson:"settings"`
}

type adminSettingsRowDoc struct {
	Key     string `bson:"key"`
	Value   bool   `bson:"value"`
	Was     bool   `bson:"was"`
	Default bool   `bson:"default"`
	Source  string `bson:"source"`
}

// checkAlterClusterRequest checks a request: set, and stale_reads in it, and nothing else.
func checkAlterClusterRequest(req RingAdminRequest) error {
	if err := adminStray(req, "set"); err != nil {
		return err
	}
	if req.StaleReads == nil {
		return ringRefusal("alter cluster: name the setting to change, for example 'alter cluster { stale_reads: on }'. alter cluster changes stale_reads only in this release")
	}
	return nil
}

// unpackAlterClusterRequest reads the request member by member, so a key alter_cluster does not set, a
// value that is not a boolean and the reset form each get the refusal that names the fix, before the
// strict re-encoding compares the layout.
func unpackAlterClusterRequest(raw []byte) (RingAdminRequest, error) {
	members, err := bson.Raw(raw).Elements()
	if err != nil {
		return RingAdminRequest{}, ringRefusal("an alter_cluster request is a document with cmd and set: %v", err)
	}
	req := RingAdminRequest{Cmd: AdminAlterCluster}
	for _, member := range members {
		switch key := member.Key(); key {
		case "cmd":
		case "set":
			set, isDocument := member.Value().DocumentOK()
			if !isDocument {
				return RingAdminRequest{}, ringRefusal("alter cluster: set is a document of settings, for example {stale_reads: true}, and this request sends %s. %s", member.Value().Type, alterClusterFix)
			}
			on, err := unpackClusterSet(set)
			if err != nil {
				return RingAdminRequest{}, err
			}
			req.StaleReads = on
		case "reset":
			return RingAdminRequest{}, ringRefusal("alter cluster: reset is not available yet, and alter cluster sets stale_reads only. Nothing was changed. " +
				"Run 'alter cluster { stale_reads: off }' to return stale_reads to its default, off")
		default:
			return RingAdminRequest{}, ringRefusal("alter_cluster takes only set and cmd, and this request also sets %s. Remove %s", echoName(key), echoName(key))
		}
	}
	return req, nil
}

// unpackClusterSet reads the set document: stale_reads as a boolean, and no other key. It returns nil
// for an empty set, which checkAlterClusterRequest refuses.
func unpackClusterSet(set bson.Raw) (*bool, error) {
	settings, err := set.Elements()
	if err != nil {
		return nil, ringRefusal("alter cluster: set is not a valid document: %v", err)
	}
	var on *bool
	for _, setting := range settings {
		key := setting.Key()
		if key != settingStaleReads {
			if _, known := (cluster.Settings{}).Value(key); known {
				return nil, ringRefusal("alter cluster: %s is a cluster setting that alter cluster cannot change yet: it changes stale_reads only in this release, "+
					"and %s keeps its committed value. Nothing was changed. %s", echoName(key), echoName(key), alterClusterFix)
			}
			return nil, ringRefusal("alter cluster: %s is not a cluster setting, and alter cluster changes stale_reads only. Nothing was changed. %s", echoName(key), alterClusterFix)
		}
		if setting.Value().Type != bsontype.Boolean {
			return nil, ringRefusal("alter cluster: stale_reads takes on or off (a boolean on the wire), and this request sends %s. Nothing was changed. %s", setting.Value().Type, alterClusterFix)
		}
		value := setting.Value().Boolean()
		on = &value
	}
	return on, nil
}

// checkAlterClusterReply checks an alter_cluster reply; zeroRest says no other member is set.
func checkAlterClusterReply(reply RingAdminReply, zeroRest bool) error {
	settings := reply.Settings
	if settings == nil || !zeroRest {
		return ringRefusal("an alter_cluster reply is node_id, state_seq and settings, and nothing else")
	}
	if len(settings.NodeID) == 0 || len(settings.NodeID) > ringMaxName || !utf8.ValidString(settings.NodeID) {
		return ringRefusal("an alter_cluster reply has a node_id of %d bytes (or not valid UTF-8) and it is 1 to %d bytes of UTF-8", len(settings.NodeID), ringMaxName)
	}
	if settings.StateSeq < 1 {
		return ringRefusal("an alter_cluster reply has state_seq %d and it is 1 or more", settings.StateSeq)
	}
	if len(settings.Rows) != 1 || settings.Rows[0].Key != settingStaleReads {
		return ringRefusal("an alter_cluster reply holds one settings row, stale_reads, and this one holds %d", len(settings.Rows))
	}
	row := settings.Rows[0]
	want := settingSourceDefault
	if row.Value != row.Default {
		want = settingSourceSet
	}
	if row.Source != want {
		return ringRefusal("an alter_cluster reply row has value %t, default %t and source %q, and the source is %q when the value differs from the default and %q when it does not",
			row.Value, row.Default, row.Source, settingSourceSet, settingSourceDefault)
	}
	return nil
}

func alterClusterReplyDocOf(settings *RingAdminSettings) adminClusterReplyDoc {
	rows := make([]adminSettingsRowDoc, 0, len(settings.Rows))
	for _, row := range settings.Rows {
		rows = append(rows, adminSettingsRowDoc(row))
	}
	return adminClusterReplyDoc{Cmd: AdminAlterCluster, NodeID: settings.NodeID, StateSeq: settings.StateSeq, Settings: rows}
}

func unpackAlterClusterReply(raw []byte) (RingAdminReply, error) {
	var doc adminClusterReplyDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingAdminReply{}, ringRefusal("an alter_cluster reply is a document with cmd, node_id, state_seq and settings, in that order: %v", err)
	}
	rows := make([]RingAdminSetting, 0, len(doc.Settings))
	for _, row := range doc.Settings {
		rows = append(rows, RingAdminSetting(row))
	}
	return RingAdminReply{Cmd: AdminAlterCluster, Settings: &RingAdminSettings{NodeID: doc.NodeID, StateSeq: doc.StateSeq, Rows: rows}}, nil
}

// alterClusterDenied is the PERMISSION_DENIED answer of alter_cluster (it names the role the session lacks).
func alterClusterDenied() error {
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot run that command: alter cluster changes settings every member runs on, " +
		"and is run by the cluster-manager role granted on every database (cluster-manager@*). Nothing was done. " +
		"Ask an administrator to run 'grant role cluster-manager@* to <user>' if the user should run it"}
}

// serveAlterCluster authorizes the class once, with no database, before it reads anything, then commits
// stale_reads through Node.SetBoolSetting and answers the value this node applied after the commit.
func (s *ringServer) serveAlterCluster(ctx context.Context, req RingAdminRequest) (RingAdminReply, error) {
	if err := s.authz.Authorize(ctx, RingAccess{Class: RingClassAlterCluster}); err != nil {
		return RingAdminReply{}, alterClusterDenied()
	}
	was := s.node.topology.StaleReads()
	if err := s.node.SetBoolSetting(ctx, settingStaleReads, *req.StaleReads); err != nil {
		return RingAdminReply{}, fmt.Errorf("alter cluster: %w", err)
	}
	state := s.node.topology.Refresh()
	row := RingAdminSetting{Key: settingStaleReads, Value: state.Settings.StaleReads, Was: was, Default: cluster.DefaultSettings().StaleReads, Source: settingSourceDefault}
	if row.Value != row.Default {
		row.Source = settingSourceSet
	}
	return RingAdminReply{Cmd: req.Cmd, Settings: &RingAdminSettings{NodeID: s.node.cfg.NodeID, StateSeq: state.StateSeq, Rows: []RingAdminSetting{row}}}, nil
}
