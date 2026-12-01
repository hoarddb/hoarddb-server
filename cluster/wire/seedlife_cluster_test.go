package wire_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// seedLifeBody is a SEEDED or RETIRE body written field by field, so the test builds the same bytes
// against a build that has no incarnation in the body and against one that does.
func seedLifeBody(node string, incarnation, dbID int64, slot int) []byte {
	bits := make([]byte, 1024)
	bits[slot/8] |= 1 << (slot % 8)
	elems := bsoncore.AppendStringElement(nil, "node", node)
	elems = bsoncore.AppendInt64Element(elems, "incarnation", incarnation)
	elems = bsoncore.AppendInt64Element(elems, "db_id", dbID)
	elems = bsoncore.AppendBinaryElement(elems, "bits", bsontype.BinaryGeneric, bits)
	return bsoncore.BuildDocument(nil, elems)
}

func seedLifeRow(state cluster.ClusterState, id string) (cluster.Member, bool) {
	for _, member := range state.Members {
		if member.ID == id {
			return member, true
		}
	}
	return cluster.Member{}, false
}

func seedLifeHolds(state cluster.ClusterState, node string, dbID int64, slot int) bool {
	for _, row := range state.SeedBitmaps {
		if row.Node == node && row.DBID == dbID {
			return row.Bits[slot/8]>>(slot%8)&1 == 1
		}
	}
	return false
}

// seedLifeRelay sends one relayed proposal from member from to member to over the real pinned
// connection, as the member's reporter would, and returns the leader's answer.
func seedLifeRelay(t *testing.T, c *harness.Cluster, from, to string, id byte, kind byte, body []byte) transport.RelayReply {
	t.Helper()
	msg, err := transport.NewControlMessage(transport.Envelope{}, transport.RelayProposal{RequestID: [transport.RelayRequestIDLen]byte{id}, Kind: kind, Body: body})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := c.CallAs(from, to, transport.ChannelControl, msg)
	if err != nil {
		t.Fatalf("the relayed proposal got no answer: %v", err)
	}
	decoded, err := reply.Control()
	if err != nil {
		t.Fatalf("the answer to a relayed proposal is unreadable: %v", err)
	}
	answer, ok := decoded.(transport.RelayReply)
	if !ok {
		t.Fatalf("answered with %T, want RELAY_PROPOSAL_REPLY", decoded)
	}
	return answer
}

// TestARelayedSeededFromThePreviousLifeIsRefusedAfterAReplace: a seed report built for a member's
// first incarnation, delivered to the leader after the member was replaced at a newer one, is
// refused CONFLICT and sets nothing. The leader stamps a relayed command's BaseSeq itself (up to
// three times on STATE_MOVED) and never reads the body, so before the incarnation was in the body
// the report passed as a fresh one and set the bit the replace had cleared. The same body at the
// newer incarnation is applied, so the refusal is the incarnation's and not a refusal of every report.
//
// The delivery is made after the replace commits and not held inside the leader between its
// acceptance and its stamp: that window is a few milliseconds and no seam stops it there. The
// command takes the same path (serveRelay, relayAuthority, applyAsLeader, the state machine) either way.
//
// Red run against the tree without the guard: the old body is answered APPLIED and the replaced
// member's row holds the bit again (BUG-0970's own evidence, at the FSM, is TestSeededFromAnOlderIncarnationIsRefusedAfterAClear).
// [BREAK: delete the incarnation comparison in applySeeded.]
func TestARelayedSeededFromThePreviousLifeIsRefusedAfterAReplace(t *testing.T) {
	const database, slot = "seedlife", 7
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second, HoldSeedReports: true})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	leader := c.AwaitLeader(10 * time.Second)
	id, err := c.Node(leader).CreateDatabaseRF(ctx, database, 2)
	if err != nil {
		t.Fatalf("creating the database the reports name: %v", err)
	}
	dbID := int64(id)
	victim := ""
	for _, node := range c.Running() {
		if node != leader {
			victim = node
			break
		}
	}
	before := c.AwaitConverged(10 * time.Second)
	first, ok := seedLifeRow(before, victim)
	if !ok {
		t.Fatalf("%s has no committed row", victim)
	}
	oldBody := seedLifeBody(victim, first.Incarnation, dbID, slot)
	if got := seedLifeRelay(t, c, victim, leader, 1, cluster.CommandSeeded, oldBody); got.Status != transport.RelayApplied {
		t.Fatalf("a report from the member's current life answered %+v, want APPLIED", got)
	}

	// The member loses its directory, is committed down and is replaced at a newer incarnation: the
	// replace clears every bit it held.
	c.WipeRing(victim)
	c.RestartUnsynced(victim)
	c.Await(victim+" to be down", 30*time.Second, func() bool {
		row, _ := seedLifeRow(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		return row.State == cluster.MemberDown || row.State == cluster.MemberDead
	})
	c.Node(victim).HoldSeedReports(true)
	replaceCtx, stop := context.WithTimeout(ctx, 70*time.Second)
	defer stop()
	if _, err := c.Membership(leader).ReplaceNode(replaceCtx, victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
		t.Fatalf("replace-node %s: %v", victim, err)
	}
	c.Await(victim+" to be joining at a newer incarnation", 30*time.Second, func() bool {
		row, _ := seedLifeRow(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		return row.State == cluster.MemberJoining && row.Incarnation > first.Incarnation
	})
	leader = c.AwaitLeader(10 * time.Second)
	replaced := c.AwaitConverged(10 * time.Second)
	second, _ := seedLifeRow(replaced, victim)
	if seedLifeHolds(replaced, victim, dbID, slot) {
		t.Fatalf("the replace left %s holding bit %d", victim, slot)
	}

	for _, kind := range []byte{cluster.CommandSeeded, cluster.CommandRetire} {
		got := seedLifeRelay(t, c, victim, leader, 2+kind, kind, oldBody)
		if got.Status != transport.RelayRefused || cluster.Code(got.Code) != cluster.CodeConflict {
			t.Fatalf("a kind 0x%02x report from incarnation %d, delivered at %d, answered %+v, want a CONFLICT refusal", kind, first.Incarnation, second.Incarnation, got)
		}
	}
	after := c.AwaitConverged(10 * time.Second)
	if seedLifeHolds(after, victim, dbID, slot) {
		t.Fatalf("a report from the previous life set %s's bit %d again", victim, slot)
	}
	if after.StateSeq != replaced.StateSeq {
		t.Fatalf("refused reports moved state_seq %d -> %d", replaced.StateSeq, after.StateSeq)
	}
	if got := seedLifeRelay(t, c, victim, leader, 9, cluster.CommandSeeded, seedLifeBody(victim, second.Incarnation, dbID, slot)); got.Status != transport.RelayApplied {
		t.Fatalf("a report from the current life answered %+v, want APPLIED", got)
	}
}
