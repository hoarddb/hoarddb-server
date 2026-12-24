package wire

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// adminWriteVerbs and adminReadVerbs are the two lists that partition the admin commands by whether the
// command changes state. A verb added to AdminCommands must be placed on one of them, so the decision of
// whether its UNAVAILABLE may carry a write outcome is made by a person and not by default.
var (
	adminWriteVerbs = []string{AdminCreateDatabase, AdminCreateBucket, AdminAlterBucket, AdminDropBucket, AdminAlterDatabase,
		AdminSeedingRetry, AdminSeedingForget, AdminFinalize, AdminJoin, AdminPromote, AdminLeave, AdminRemoveNode, AdminReplaceNode,
		AdminCreateUser, AdminAlterUser, AdminDropUser, AdminGrantRole, AdminRevokeRole, AdminSyncDatabase, AdminAlterCluster}
	adminReadVerbs = []string{AdminDescribeBucket, AdminShowBuckets, AdminShowDatabases, AdminDescribeDatabase, AdminDescribeNode,
		AdminSeedingStatus, AdminUpgradeStatus, AdminShowUsers, AdminDescribeUser, AdminDumpOpen, AdminDumpKeepalive, AdminDumpClose}
)

// TestAdminReadVerbsCarryNoOutcomeAndTheListsPartitionTheVerbs: [GUARD] the write and read lists cover
// AdminCommands once each, and the answer of an admin frame that fails with an untagged error has no write
// outcome: the default belongs to the keyed write boundary, not to the funnel every frame shares.
func TestAdminReadVerbsCarryNoOutcomeAndTheListsPartitionTheVerbs(t *testing.T) {
	covered := append(slices.Clone(adminWriteVerbs), adminReadVerbs...)
	slices.Sort(covered)
	all := AdminCommands()
	slices.Sort(all)
	if !slices.Equal(covered, all) {
		t.Fatalf("the write and read lists cover %v, AdminCommands is %v: place the new verb on one list", covered, all)
	}
	node, _ := u63Fresh(t)
	server := &ringServer{node: node, authz: u70AllowAll{}}
	frame, err := server.failure(transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{1}, nil), errUntaggedAdmin)
	if err != nil {
		t.Fatal(err)
	}
	requireOutcome(t, frame, "")
}

// failingMembership, failingUpgrade and failingUsers fail every command with an error no site tagged.
type failingMembership struct{ NoMembership }

var errUntaggedWrite = errors.New("the command could not finish")

func (failingMembership) Join(context.Context, string, string, string, bool) (MembershipOutcome, error) {
	return MembershipOutcome{}, errUntaggedWrite
}
func (failingMembership) Promote(context.Context, string) (MembershipOutcome, error) {
	return MembershipOutcome{}, errUntaggedWrite
}
func (failingMembership) Leave(context.Context, string) (MembershipOutcome, error) {
	return MembershipOutcome{}, errUntaggedWrite
}
func (failingMembership) RemoveNode(context.Context, string, bool) (MembershipOutcome, error) {
	return MembershipOutcome{}, errUntaggedWrite
}
func (failingMembership) ReplaceNode(context.Context, string, string, string, bool) (MembershipOutcome, error) {
	return MembershipOutcome{}, errUntaggedWrite
}

// TestAdminWriteVerbsAreWrappedAndReadVerbsAreNot: an error no site tagged answers unknown from a state-changing
// admin verb and carries no member from a read verb.
//
// [RED on the base: the write rows answer no member]
func TestAdminWriteVerbsAreWrappedAndReadVerbsAreNot(t *testing.T) {
	node, _ := u30iFresh(t)
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{}, WithMembership(failingMembership{}))
	if err != nil {
		t.Fatal(err)
	}
	send := func(request RingAdminRequest) *transport.Frame {
		body, err := EncodeRingAdmin(request)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), body))
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	for _, request := range []RingAdminRequest{
		{Cmd: AdminJoin, NodeID: "n9", DataAddr: "127.0.0.1:1", KeyID: "k"},
		{Cmd: AdminPromote, NodeID: "n9"},
		{Cmd: AdminLeave, NodeID: "n9"},
		{Cmd: AdminRemoveNode, NodeID: "n9"},
		{Cmd: AdminReplaceNode, NodeID: "n9", DataAddr: "127.0.0.1:1", KeyID: "k"},
	} {
		t.Run(request.Cmd, func(t *testing.T) { requireOutcome(t, send(request), "unknown") })
	}
	t.Run("create_bucket with an untagged error from its sender", func(t *testing.T) {
		config := node.creator.cfg
		config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: refusesAt(0, errUntaggedWrite)}
		node.creator = NewCreateBucket(config)
		requireOutcome(t, send(RingAdminRequest{Cmd: AdminCreateBucket, Database: u30iDB, Name: "Fresh", Fields: u75Fields()}), "unknown")
	})
	t.Run("a read verb that fails carries no member", func(t *testing.T) {
		frame := send(RingAdminRequest{Cmd: AdminDescribeBucket, Database: u30iDB, Bucket: "Nowhere"})
		if frame.Opcode != transport.OpError {
			t.Fatalf("describe of a missing bucket answered %s", frame.Opcode)
		}
		if word, found := outcomeMemberOf(t, frame.Payload); found {
			t.Fatalf("a read verb carries write_outcome %q", word)
		}
	})
}
