package wire

import (
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestEveryAdminReplyStartsWithCmd: every RING_ADMIN reply document opens with the member "cmd". A client's RING_REPLY
// decoder refuses a document that holds a top-level cmd, and that refusal is the only thing that keeps a misrouted
// admin payload (its more and cursor members are RING_REPLY members too) from decoding as a successful empty reply.
// One sample reply per Admin* command; a command added without a sample fails the count.
func TestEveryAdminReplyStartsWithCmd(t *testing.T) {
	fields := []RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}}
	row := RingUserRow{Name: "ada", Roles: []RingUserGrant{}, Enabled: true, Revision: 1}
	member := &RingAdminMembership{Epoch: 1, StateSeq: 2, Result: "done"}
	samples := []RingAdminReply{
		{Cmd: AdminCreateDatabase, DatabaseID: 1, RF: 1, Storage: AdminStorageDisk},
		{Cmd: AdminAlterDatabase, DatabaseID: 1, RF: 2, WasRF: 1, CopiesReady: 1, CopiesTotal: 2},
		{Cmd: AdminSyncDatabase, DatabaseID: 1, SyncedNodes: 3},
		{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 1, Storage: AdminStorageDisk, Buckets: []RingAdminListed{}},
		{Cmd: AdminShowDatabases, Databases: []RingAdminDatabase{}},
		{Cmd: AdminCreateBucket, BucketID: 1, State: "active", DeclVersion: 1, SchemaVersionSeen: 1, Fields: fields},
		{Cmd: AdminAlterBucket, BucketID: 1, State: "active", DeclVersion: 2, SchemaVersionSeen: 2, Fields: fields},
		{Cmd: AdminDescribeBucket, BucketID: 1, State: "active", DeclVersion: 1, SchemaVersionSeen: 1, Fields: fields},
		{Cmd: AdminDropBucket, BucketID: 1, State: "dropping"},
		{Cmd: AdminShowBuckets, Buckets: []RingAdminListed{}},
		{Cmd: AdminDescribeNode, Node: &RingAdminNode{NodeID: "node-a", Version: "devel", MemberState: "active", Members: 1, Voters: 1, Epoch: 1, Leader: "node-a", DefaultRF: 1, Serving: ServingOK, StateRange: "1-1"}},
		{Cmd: AdminJoin, Membership: member},
		{Cmd: AdminPromote, Membership: member},
		{Cmd: AdminLeave, Membership: member},
		{Cmd: AdminRemoveNode, Membership: member},
		{Cmd: AdminReplaceNode, Membership: member},
		{Cmd: AdminUpgradeStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, Members: []RingAdminUpgradeMember{}}},
		{Cmd: AdminFinalize, Membership: member},
		{Cmd: AdminSeedingStatus, Seeding: &RingAdminSeeding{Rows: []RingAdminSeedRow{}}},
		{Cmd: AdminSeedingRetry, Seeding: &RingAdminSeeding{Database: "app", Slot: 1}},
		{Cmd: AdminSeedingForget, Seeding: &RingAdminSeeding{Database: "app", Slot: 1}},
		{Cmd: AdminCreateUser, Users: &RingAdminUsers{Name: "ada", Revision: 1, Result: "created"}},
		{Cmd: AdminAlterUser, Users: &RingAdminUsers{Name: "ada", Revision: 2, Result: "altered"}},
		{Cmd: AdminDropUser, Users: &RingAdminUsers{Name: "ada", Revision: 3, Result: "dropped"}},
		{Cmd: AdminGrantRole, Users: &RingAdminUsers{Name: "ada", Revision: 4, Result: "granted"}},
		{Cmd: AdminRevokeRole, Users: &RingAdminUsers{Name: "ada", Revision: 5, Result: "revoked"}},
		{Cmd: AdminShowUsers, Users: &RingAdminUsers{Users: []RingUserRow{row}}},
		{Cmd: AdminDescribeUser, Users: &RingAdminUsers{DropSeq: 1, User: &row}},
		{Cmd: AdminDumpOpen, Snapshot: make([]byte, 16), SnapshotEpoch: 1, Nodes: 1, ExpiresMs: 1800000, IdleMs: 60000},
		{Cmd: AdminDumpKeepalive, Nodes: 1, ExpiresMs: 1800000},
		{Cmd: AdminDumpClose, Nodes: 1},
		{Cmd: AdminAlterCluster, Settings: &RingAdminSettings{NodeID: "node-a", StateSeq: 2, Rows: []RingAdminSetting{{Key: "stale_reads", Value: true, Source: "set"}}}},
	}
	// The expected set is the server's own list of commands, the one its refusal names, so a command added there
	// without a sample here fails (the list is joined with ", " and a final " or ").
	want := strings.Split(strings.ReplaceAll(adminCommands, " or ", ", "), ", ")
	have := make([]string, 0, len(samples))
	for _, sample := range samples {
		have = append(have, sample.Cmd)
	}
	slices.Sort(want)
	slices.Sort(have)
	if !slices.Equal(want, have) {
		t.Fatalf("sample replies are for %v, the server's commands are %v: add the new command's sample", have, want)
	}
	for _, sample := range samples {
		raw, err := EncodeRingAdminReply(sample)
		if err != nil {
			t.Errorf("%s: the sample reply does not encode: %v", sample.Cmd, err)
			continue
		}
		members, err := bson.Raw(raw).Elements()
		if err != nil || len(members) == 0 || members[0].Key() != "cmd" {
			t.Errorf("%s reply does not open with cmd (members %v, %v)", sample.Cmd, memberKeys(members), err)
		}
	}
}

func memberKeys(members []bson.RawElement) []string {
	keys := make([]string, 0, len(members))
	for _, element := range members {
		keys = append(keys, element.Key())
	}
	return keys
}
