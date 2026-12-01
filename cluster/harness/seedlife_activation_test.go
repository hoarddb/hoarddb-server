package harness_test

import (
	"maps"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// lateSeedBody is a SEEDED body that names every slot of the database as held, stamped with the
// incarnation the sender read. It is written field by field so the same bytes go to a build whose
// body has no incarnation.
func lateSeedBody(node string, incarnation, dbID int64) []byte {
	all := make([]byte, 1024)
	for i := range all {
		all[i] = 0xFF
	}
	elems := bsoncore.AppendStringElement(nil, "node", node)
	elems = bsoncore.AppendInt64Element(elems, "incarnation", incarnation)
	elems = bsoncore.AppendInt64Element(elems, "db_id", dbID)
	elems = bsoncore.AppendBinaryElement(elems, "bits", bsontype.BinaryGeneric, all)
	return bsoncore.BuildDocument(nil, elems)
}

// TestAWipedReplacedMemberIsNotActivatedByALateReportFromItsPreviousLife: a member is wiped and
// replaced while its previous life still has a seed report in flight that claims every pair as
// held. The report reaches the leader after the replace cleared the member's bits. If it set them,
// the activation gate, which counts only those bits, would pass the joiner, and a member with an
// empty directory would be activated for pairs whose only other copies it then displaces. The
// replaced member's own reports are held, so only the late report could open the gate, and the
// member must stay joining with no bit committed.
// [BREAK: delete the incarnation comparison in applySeeded.]
func TestAWipedReplacedMemberIsNotActivatedByALateReportFromItsPreviousLife(t *testing.T) {
	const database = "latelife"
	profile := maps.Clone(harness.P0)
	profile["dead_ms"] = 60000
	c := harness.NewCluster(t, 3, harness.Options{Timings: profile, JoinerActivation: true, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, database, 2, 12)
	victim := followerOf(t, c)
	leader := c.AwaitLeader(10 * time.Second)
	first, _ := memberOf(c.Node(leader).State(), victim)
	state := c.Node(leader).State()
	var dbID int64
	for _, row := range state.Databases {
		if row.Name == database {
			dbID = row.ID
		}
	}
	if dbID == 0 {
		t.Fatalf("database %q is not committed", database)
	}
	late := lateSeedBody(victim, first.Incarnation, dbID)

	wipeAndAwaitDown(t, c, victim)
	// Its own reports stay held, so the only report that can open its gate is the late one.
	c.Node(victim).HoldSeedReports(true)
	if _, err := replaceOnceReported(t, c, otherRunning(t, c, victim), victim); err != nil {
		t.Fatalf("replace-node %s: %v", victim, err)
	}
	row := awaitRowIn(t, c, victim, 30*time.Second, cluster.MemberJoining)
	if row.Incarnation <= first.Incarnation {
		t.Fatalf("%s was replaced at incarnation %d, not newer than %d", victim, row.Incarnation, first.Incarnation)
	}

	leader = c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second) // every member has applied the replace and the admission, so the leader takes the victim's connection
	hello := c.Node(victim).Hello()
	t.Logf("delivering from %s (hello incarnation %d, row incarnation %d, row state %s) to leader %s, first life %d", victim, hello.Incarnation, row.Incarnation, row.State, leader, first.Incarnation)
	got := relayCall(t, c, victim, leader, transport.ChannelControl, relayMessage(t, 70, cluster.CommandSeeded, late))
	if got.Status != transport.RelayRefused || cluster.Code(got.Code) != cluster.CodeConflict {
		// Not fatal: the watch below shows what the accepted report did to the member.
		t.Errorf("a SEEDED from the previous life answered %+v, want REFUSED CONFLICT", got)
	}

	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		now := c.Node(c.AwaitLeader(10 * time.Second)).State()
		member, _ := memberOf(now, victim)
		if member.State != cluster.MemberJoining {
			t.Fatalf("the wiped %s is %s after a late report from its previous life: it was activated for pairs it does not hold", victim, member.State)
		}
		if seedRowHas(now, victim, dbID, 0, 1, 8191) {
			t.Fatalf("a late report from the previous life set %s's bits again", victim)
		}
	}
}
