package harness_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1046CatchUp is the catch_up member of one describe_node answer, read from the reply's bytes
// the way a driver reads them; present is false when the answer carries no such member.
type bug1046CatchUp struct {
	present                       bool
	pairsBehind, held, seedingNow int64
	checked                       bool
	serving                       string
}

func (s bug1046CatchUp) String() string {
	if !s.present {
		return fmt.Sprintf("serving %q and no catch_up member", s.serving)
	}
	return fmt.Sprintf("serving %q, catch_up{pairs_behind: %d, held: %d, seeding: %d, checked: %t}", s.serving, s.pairsBehind, s.held, s.seedingNow, s.checked)
}

// words is the Catch-up line 'status' prints for this answer.
func (s bug1046CatchUp) words() string {
	return cluster.CatchUpStatus(cluster.CatchUp{PairsBehind: s.pairsBehind, Held: s.held, Seeding: s.seedingNow, Checked: s.checked})
}

// bug1046Describe sends describe_node to the node's ring handler, the frame 'status' and every
// driver send, and reads the reply document member by member.
func bug1046Describe(t *testing.T, c *harness.Cluster, node string) bug1046CatchUp {
	t.Helper()
	handler, err := wire.NewRingHandler(c.Node(node), batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := handler(proofCtx(t), transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0x10, 0x46}, payload))
	if err != nil || reply.Opcode != transport.OpRingReply {
		t.Fatalf("describe_node on %s: %v %v", node, reply, err)
	}
	var members bson.D
	if err := bson.Unmarshal(reply.Payload, &members); err != nil {
		t.Fatalf("describe_node on %s answered a document that does not decode: %v", node, err)
	}
	var read bug1046CatchUp
	for _, member := range members {
		switch member.Key {
		case "serving":
			read.serving, _ = member.Value.(string)
		case "catch_up":
			inner, isDocument := member.Value.(bson.D)
			if !isDocument {
				t.Fatalf("describe_node on %s has catch_up of type %T, want a document", node, member.Value)
			}
			read.present = true
			for _, count := range inner {
				switch count.Key {
				case "pairs_behind":
					read.pairsBehind, _ = count.Value.(int64)
				case "held":
					read.held, _ = count.Value.(int64)
				case "seeding":
					read.seedingNow, _ = count.Value.(int64)
				case "checked":
					read.checked, _ = count.Value.(bool)
				}
			}
		}
	}
	return read
}

// TestBUG1046StatusNamesThePairsBehindAfterARestart (BUG-1046): a restarted member answered
// describe_node with serving ok and nothing else while thousands of its copies were still behind
// their owners, so an operator (the RU-6 rig) stopped the next node and lost a write acknowledged
// with one copy. Three nodes hold one RF 2 database. A follower is killed, the third node is
// stalled (silent, not committed down) and the follower is reopened: the pairs it copies from the
// stalled owner cannot catch up. Its describe_node answer must carry catch_up with the pairs behind
// and say it has checked its copies, and its words must name the count and say that stopping another
// node is not safe, with the fix; once the third node answers again the answer must reach 0 and the
// words carry no warning.
func TestBUG1046StatusNamesThePairsBehindAfterARestart(t *testing.T) {
	c := proofSetup(t, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	follower, third := "", ""
	for _, id := range c.IDs() {
		switch {
		case id == leaderID:
		case follower == "":
			follower = id
		default:
			third = id
		}
	}
	c.Await("every copy of the database seeded", 2*time.Minute, seededAll(c, 2*8192))
	c.AwaitLeases(30 * time.Second)

	c.Kill(follower)
	c.Stall(third, true)
	// A node does not close while a member it waits on is silent: end the stall before the
	// cluster's cleanup runs, whichever way the test ends.
	defer c.Stall(third, false)
	c.RestartUnsynced(follower)

	var behind bug1046CatchUp
	c.Await("the restarted member to say how many of its pairs are behind", time.Minute, func() bool {
		behind = bug1046Describe(t, c, follower)
		return behind.present && behind.checked && behind.pairsBehind > 0
	})
	if !behind.present || !behind.checked || behind.pairsBehind <= 0 || behind.pairsBehind > 8192 {
		t.Fatalf("the restarted member with a silent owner answered %s; want catch_up with 1 to 8192 pairs behind and checked", behind)
	}
	words := behind.words()
	for _, want := range []string{fmt.Sprintf("%d pair", behind.pairsBehind), "of this node's copies", "behind",
		"Stopping another node now can lose writes acknowledged with one copy", "(run 'status' again)"} {
		if !strings.Contains(words, want) {
			t.Fatalf("the Catch-up line for %s is %q, which does not say %q", behind, words, want)
		}
	}
	t.Logf("BUG-1046: %s restarted with %s silent answers %s: Catch-up: %s", follower, third, behind, words)

	c.Stall(third, false)
	var after bug1046CatchUp
	c.Await("the restarted member to say it has caught up", 3*time.Minute, func() bool {
		after = bug1046Describe(t, c, follower)
		return after.present && after.checked && after.pairsBehind == 0 && after.held == 0 && after.seedingNow == 0
	})
	if words := after.words(); words != "0 pairs behind" {
		t.Fatalf("the Catch-up line of a member that has caught up is %q, want no warning", words)
	}
	t.Logf("BUG-1046: once %s answers again %s answers %s: Catch-up: %s", third, follower, after, after.words())
}

// TestBUG1046ALoneMemberSaysItHasCaughtUp: a cluster of one has no owner to be behind and no other
// node to stop, so its Catch-up line must settle on "0 pairs behind" by itself and never keep the
// warning: the first pass that sets checked runs on a lone member too.
func TestBUG1046ALoneMemberSaysItHasCaughtUp(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{})
	lone := c.AwaitLeader(10 * time.Second)
	if _, err := c.Node(lone).CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	var answer bug1046CatchUp
	c.Await("the lone member to say it has caught up", 30*time.Second, func() bool {
		answer = bug1046Describe(t, c, lone)
		return answer.present && answer.words() == "0 pairs behind"
	})
	t.Logf("BUG-1046: the lone member %s answers %s", lone, answer)
}
