package wire

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The RU-4 acceptance tests of the admin wire (RU-4 acceptance tests).
// The cmd words and the two classes are declared here, not read from the package, so a test never
// depends on the stub: the build adds AdminUpgradeStatus, AdminFinalize and the two classes, and
// these constants are the contract they must equal. No test calls t.Parallel.
const (
	ru4CmdStatus   = "upgrade_status"
	ru4CmdFinalize = "finalize"

	// ru4ClassUpgradeStatus and ru4ClassFinalize are the next two numbers after RingClassDescribeUser
	// (0xFB). 0x9F, where the spec put finalize, is RingClassAlterDatabase.
	ru4ClassUpgradeStatus RingClass = 0xFC
	ru4ClassFinalize      RingClass = 0xFD
)

// TestTheUpgradeCommandsRoundTripAndAreStrict (W1, D2 and D3): finalize carries to (1 to 255) and
// nothing else, upgrade_status carries nothing, the status reply carries the version, the next
// version, the common version, the omitted count and at most 64 rows with the bounds of the note,
// and the finalize reply is the membership reply. The decoder is strict: hostile bytes (a stray
// member, a wrong type, the members out of order) are refused, not just a request that will not
// encode. A member another command carries is refused, as for every
// command. Against: the commands unknown to the codec.
func TestTheUpgradeCommandsRoundTripAndAreStrict(t *testing.T) {
	for _, req := range []RingAdminRequest{{Cmd: ru4CmdStatus}, {Cmd: ru4CmdFinalize, To: 8}, {Cmd: ru4CmdFinalize, To: 255}, {Cmd: ru4CmdFinalize, To: 1}} {
		raw, err := EncodeRingAdmin(req)
		if err != nil {
			t.Errorf("%+v does not encode: %v", req, err)
			continue
		}
		got, err := DecodeRingAdmin(raw)
		if err != nil || !reflect.DeepEqual(got, req) {
			t.Errorf("round trip of %+v gave %+v, %v", req, got, err)
		}
	}

	refused := map[string]RingAdminRequest{
		"finalize with no target":             {Cmd: ru4CmdFinalize},
		"finalize to 0":                       {Cmd: ru4CmdFinalize, To: 0},
		"finalize to 256":                     {Cmd: ru4CmdFinalize, To: 256},
		"finalize to a negative number":       {Cmd: ru4CmdFinalize, To: -1},
		"finalize with a node":                {Cmd: ru4CmdFinalize, To: 8, NodeID: "n1"},
		"upgrade_status with a target":        {Cmd: ru4CmdStatus, To: 8},
		"upgrade_status with a limit":         {Cmd: ru4CmdStatus, Limit: new(int32)},
		"describe_node with a target":         {Cmd: AdminDescribeNode, To: 8},
		"a membership command with a target":  {Cmd: AdminPromote, NodeID: "n1", To: 8},
		"upgrade_status with a database name": {Cmd: ru4CmdStatus, Database: "app"},
	}
	for name, req := range refused {
		if _, err := EncodeRingAdmin(req); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
	if _, err := EncodeRingAdmin(RingAdminRequest{Cmd: ru4CmdFinalize}); err == nil || !strings.Contains(err.Error(), "finalize") || !strings.Contains(err.Error(), "1 to 255") {
		t.Errorf("the refusal of a finalize with no target is %v, want it to name finalize and the range 1 to 255", err)
	}

	member := func(id string, ready bool, reason string) RingAdminUpgradeMember {
		return RingAdminUpgradeMember{NodeID: id, Build: "1.4.0", Min: 7, Max: 8, Ready: ready, Reason: reason}
	}
	good := RingAdminReply{Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 9, CommonVersion: 8, Omitted: 0, Ready: 1, Total: 3, Members: []RingAdminUpgradeMember{
		member("n3", false, "runs versions up to 7"), {NodeID: "n4", Reason: "did not answer (connection refused)"}, member("n1", true, ""),
	}}}
	raw, err := EncodeRingAdminReply(good)
	if err != nil {
		t.Fatalf("an upgrade_status reply does not encode: %v", err)
	}
	if got, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(got, good) {
		t.Errorf("round trip of the status reply gave %+v, %v", got, err)
	}
	none := RingAdminReply{Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, Total: 1, Members: []RingAdminUpgradeMember{member("n1", false, "")}}}
	level := RingAdminReply{Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, CommonVersion: 7, Total: 1, Members: []RingAdminUpgradeMember{member("n1", false, "")}}}
	if _, err := EncodeRingAdminReply(level); err != nil {
		t.Errorf("a status reply whose common version is the cluster version and whose next version is 0 was refused: %v", err)
	}
	if _, err := EncodeRingAdminReply(none); err != nil {
		t.Errorf("a status reply with next_version 0 (nothing above the version) was refused: %v", err)
	}

	many := make([]RingAdminUpgradeMember, 65)
	for i := range many {
		many[i] = member(fmt.Sprintf("n%02d", i), true, "") // unique ids: only a row bound can refuse them
	}
	for name, reply := range map[string]RingAdminReply{
		"65 rows":                               {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Members: many}},
		"a negative omitted count":              {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Omitted: -1}},
		"a next version not above":              {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 7}},
		"cluster version 0":                     {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 0, NextVersion: 8}},
		"a reason of 256 bytes":                 {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, Members: []RingAdminUpgradeMember{member("n1", false, strings.Repeat("r", 256))}}},
		"a build of 65 bytes":                   {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, Members: []RingAdminUpgradeMember{{NodeID: "n1", Build: strings.Repeat("b", 65)}}}},
		"a common version below":                {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 9, CommonVersion: 6}},
		"a common version past":                 {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 9, CommonVersion: 10}},
		"a common version, no next":             {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, CommonVersion: 8}},
		"no upgrade member":                     {Cmd: ru4CmdStatus},
		"a node member":                         {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7}, Node: &RingAdminNode{}},
		"ready above total":                     {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Ready: 2, Total: 1, Members: []RingAdminUpgradeMember{member("n1", true, "")}}},
		"a total that is not rows plus omitted": {Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Ready: 1, Total: 5, Omitted: 1, Members: []RingAdminUpgradeMember{member("n1", true, "")}}},
	} {
		// Every case but the two above states a total that agrees with its rows, so each is refused for the one defect it names.
		if u := reply.Upgrade; u != nil && u.Total == 0 && u.Ready == 0 && u.Omitted >= 0 {
			u.Total = int32(len(u.Members)) + u.Omitted
		}
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("the reply with %s was encoded", name)
		}
	}

	// More than 64 members, some not ready: the report carries 64 rows (the not-ready ones first), the
	// omitted count, and Ready and Total over all of them, so a client prints "68 of 70" and not "62 of 70".
	rows := make([]RingAdminUpgradeMember, 64)
	for i := range rows {
		rows[i] = member(fmt.Sprintf("n%02d", i), i >= 2, "")
	}
	big := RingAdminReply{Cmd: ru4CmdStatus, Upgrade: &RingAdminUpgrade{ClusterVersion: 7, NextVersion: 8, Omitted: 6, Ready: 68, Total: 70, Members: rows}}
	bigRaw, err := EncodeRingAdminReply(big)
	if err != nil {
		t.Fatalf("a status reply of 70 members, 2 not ready, does not encode: %v", err)
	}
	if got, err := DecodeRingAdminReply(bigRaw); err != nil || !reflect.DeepEqual(got, big) {
		t.Errorf("round trip of the 70-member reply gave %+v, %v", got, err)
	}

	// Hostile bytes: the decoder re-encodes what it read and compares, so each of these is refused on the
	// way in, not only at the encoder.
	doc := func(elements ...bson.E) []byte {
		raw, err := bson.Marshal(bson.D(elements))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	status, finalize := bson.E{Key: "cmd", Value: ru4CmdStatus}, bson.E{Key: "cmd", Value: ru4CmdFinalize}
	for name, raw := range map[string][]byte{
		"finalize with a stray member":        doc(finalize, bson.E{Key: "to", Value: int32(8)}, bson.E{Key: "extra", Value: int32(1)}),
		"finalize with to as int64":           doc(finalize, bson.E{Key: "to", Value: int64(8)}),
		"finalize with to as text":            doc(finalize, bson.E{Key: "to", Value: "8"}),
		"finalize with to written twice":      doc(finalize, bson.E{Key: "to", Value: int32(8)}, bson.E{Key: "to", Value: int32(8)}),
		"finalize with to before cmd":         doc(bson.E{Key: "to", Value: int32(8)}, finalize),
		"finalize with no to":                 doc(finalize),
		"upgrade_status with a stray to":      doc(status, bson.E{Key: "to", Value: int32(8)}),
		"upgrade_status with an empty cursor": doc(status, bson.E{Key: "cursor", Value: []byte{}}),
		"describe_node with a stray to":       doc(bson.E{Key: "cmd", Value: AdminDescribeNode}, bson.E{Key: "to", Value: int32(8)}),
	} {
		if got, err := DecodeRingAdmin(raw); err == nil {
			t.Errorf("%s was decoded as %+v", name, got)
		}
	}
	for name, raw := range map[string][]byte{
		"a status reply with the members before the versions": doc(bson.E{Key: "cmd", Value: ru4CmdStatus}, bson.E{Key: "members", Value: bson.A{}}, bson.E{Key: "cluster_version", Value: int32(7)}),
		"a status reply with a stray member":                  doc(bson.E{Key: "cmd", Value: ru4CmdStatus}, bson.E{Key: "cluster_version", Value: int32(7)}, bson.E{Key: "members", Value: bson.A{}}, bson.E{Key: "extra", Value: int32(1)}),
		"a status reply with cluster_version as int64":        doc(bson.E{Key: "cmd", Value: ru4CmdStatus}, bson.E{Key: "cluster_version", Value: int64(7)}, bson.E{Key: "members", Value: bson.A{}}),
	} {
		if got, err := DecodeRingAdminReply(raw); err == nil {
			t.Errorf("%s was decoded as %+v", name, got)
		}
	}

	done := RingAdminReply{Cmd: ru4CmdFinalize, Membership: &RingAdminMembership{Epoch: 3, StateSeq: 40, Result: "the cluster now runs version 8"}}
	raw, err = EncodeRingAdminReply(done)
	if err != nil {
		t.Fatalf("a finalize reply does not encode: %v", err)
	}
	if got, err := DecodeRingAdminReply(raw); err != nil || !reflect.DeepEqual(got, done) {
		t.Errorf("round trip of the finalize reply gave %+v, %v", got, err)
	}
}

// TestTheUpgradeClassesAreListedAndNeverOnTheWire (W2, D3): the two classes are the next two
// numbers after the user classes, are listed by RingClasses so every table that walks the list
// decides them, and no other class shares their numbers. Against: classes missing from the list.
func TestTheUpgradeClassesAreListedAndNeverOnTheWire(t *testing.T) {
	seen := map[RingClass]int{}
	for _, class := range RingClasses() {
		seen[class]++
	}
	for name, class := range map[string]RingClass{"upgrade_status": ru4ClassUpgradeStatus, "finalize": ru4ClassFinalize} {
		if seen[class] != 1 {
			t.Errorf("class 0x%02x of %s is listed %d times by RingClasses, want once", class, name, seen[class])
		}
	}
	if len(RingClasses()) != len(seen) {
		t.Errorf("RingClasses lists %d entries of %d distinct classes: a number is used twice", len(RingClasses()), len(seen))
	}
}

// ru4Upgrade is a fake UpgradeOps that records its calls.
type ru4Upgrade struct {
	mu    sync.Mutex
	calls []string
}

func (o *ru4Upgrade) UpgradeStatus(context.Context) (cluster.UpgradeReport, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, "status")
	return cluster.UpgradeReport{ClusterVersion: 7, Next: 8, Total: 2, Ready: 1, Rows: []cluster.UpgradeRow{
		{ID: "n2", Reason: "did not answer (timed out)"}, {ID: "n1", Build: "1.4.0", Min: 7, Max: 8, Answered: true, Ready: true},
	}}, nil
}

func (o *ru4Upgrade) Finalize(_ context.Context, to uint8) (MembershipOutcome, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, "finalize "+string('0'+rune(to)))
	return MembershipOutcome{Epoch: 3, StateSeq: 40, Result: "the cluster now runs version 8"}, nil
}

// TestTheHandlerAuthorizesTheUpgradeCommandsOnceAndDispatches (W3, D2 and D3): each command is
// authorized as its own class with no database, exactly once, then reaches the matching UpgradeOps
// method, and the reply carries the outcome; a refused session reaches nothing and learns one text
// that names the role it lacks and no node. Against: no handler for the commands.
func TestTheHandlerAuthorizesTheUpgradeCommandsOnceAndDispatches(t *testing.T) {
	for _, tc := range []struct {
		req   RingAdminRequest
		class RingClass
		call  string
	}{
		{RingAdminRequest{Cmd: ru4CmdStatus}, ru4ClassUpgradeStatus, "status"},
		{RingAdminRequest{Cmd: ru4CmdFinalize, To: 8}, ru4ClassFinalize, "finalize 8"},
	} {
		gate, ops := &c6Gate{}, &ru4Upgrade{}
		reply := u75Reply(t, c6Serve(t, gate, tc.req, WithUpgrade(ops)))
		if len(gate.asked) != 1 || gate.asked[0] != (RingAccess{Class: tc.class}) {
			t.Errorf("%s: asked %+v, want one class-only ask of 0x%02x", tc.req.Cmd, gate.asked, tc.class)
		}
		if len(ops.calls) != 1 || ops.calls[0] != tc.call {
			t.Errorf("%s: ops saw %q, want %q", tc.req.Cmd, ops.calls, tc.call)
		}
		switch tc.req.Cmd {
		case ru4CmdStatus:
			if reply.Upgrade == nil || reply.Upgrade.ClusterVersion != 7 || reply.Upgrade.NextVersion != 8 || len(reply.Upgrade.Members) != 2 || reply.Upgrade.Members[0].NodeID != "n2" {
				t.Errorf("status reply %+v", reply)
			}
		case ru4CmdFinalize:
			if reply.Membership == nil || reply.Membership.Epoch != 3 || reply.Membership.StateSeq != 40 || reply.Membership.Result != "the cluster now runs version 8" {
				t.Errorf("finalize reply %+v", reply)
			}
		}

		denied, ops := &c6Gate{deny: true}, &ru4Upgrade{}
		frame := c6Serve(t, denied, tc.req, WithUpgrade(ops))
		refusal := u66Refusal(t, frame, cluster.CodePermissionDenied)
		if len(ops.calls) != 0 {
			t.Errorf("%s: a refused session reached the ops: %q", tc.req.Cmd, ops.calls)
		}
		if tc.req.Cmd == ru4CmdFinalize && !strings.Contains(refusal.Message, "root") {
			t.Errorf("the denial of finalize %q does not name the role root", refusal.Message)
		}
		if tc.req.Cmd == ru4CmdStatus && !strings.Contains(refusal.Message, "cluster-manager") {
			t.Errorf("the denial of upgrade_status %q does not name the role cluster-manager", refusal.Message)
		}
	}
}

// TestTheMoreThanOneReleaseNewerJoinTextQuotesTheStatements (W4, D6): the join refusal for a node
// more than one release newer names the two statements of cluster-version spec 7.6, so the
// operator reads the lines to run. Against: the unquoted "finalize the cluster" of RU-2's text.
func TestTheMoreThanOneReleaseNewerJoinTextQuotesTheStatements(t *testing.T) {
	refusal := joinRangeText(joinRefusal{ID: "n4", Addr: "n4-host:7000", Build: "1.5.0",
		Joiner: cluster.StateRange{Min: 8, Max: 9, Writes: 8}, Leader: cluster.StateRange{Min: 7, Max: 7, Writes: 7}})
	for _, want := range []string{"('status upgrade', 'finalize to <n>')", "then run 'join n4@n4-host:7000' again."} {
		if !strings.Contains(refusal.Error(), want) {
			t.Errorf("the refusal %q does not say %q", refusal, want)
		}
	}
}
