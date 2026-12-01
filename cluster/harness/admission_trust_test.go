package harness_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

func controlProbe(t *testing.T) transport.Message {
	t.Helper()
	msg, err := transport.NewControlMessage(transport.Envelope{}, transport.PepperRequest{Nonce: [transport.PepperNonceLen]byte{7}})
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// TestAJoinedMemberIsBelievedByEveryMemberWithoutARestart: [admission spec S2a, the operator's
// first pain: adding a node meant pinning its key in every member's configuration and restarting
// each. Here no member is started with the newcomer's key. Before the join a member closes the
// newcomer's connection in the TLS handshake; after the join commits, the same member serves it,
// with nothing restarted, because the key is in the row it applied. A key that is not the
// committed one is refused under the member's name even though the TLS layer was told to let it
// through]. Red while a member believes only the keys it was started with.
func TestAJoinedMemberIsBelievedByEveryMemberWithoutARestart(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	leader := c.AwaitLeader(10 * time.Second)
	follower := followerOf(t, c)
	members := c.IDs()
	joiner := c.OpenJoiner()
	probe := controlProbe(t)
	for _, member := range members {
		if _, known := c.Node(member).KeyOf(joiner); known {
			t.Fatalf("%s holds a key for %s before any join: the test would prove nothing", member, joiner)
		}
	}
	if _, err := c.CallAs(joiner, follower, transport.ChannelControl, probe); handlerRan(err) {
		t.Fatalf("%s served a connection from %s, which no row names yet (answer: %v)", follower, joiner, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false); err != nil {
		t.Fatalf("join: %v", err)
	}
	for _, member := range members {
		c.Await(member+" to apply "+joiner+"'s row", 20*time.Second, func() bool {
			row, ok := memberOf(c.Node(member).State(), joiner)
			return ok && row.State == cluster.MemberActive
		})
		row, _ := memberOf(c.Node(member).State(), joiner)
		want, _ := c.Node(joiner).KeyOf(joiner)
		if got := cluster.KeyID(row.PublicKey); got != want {
			t.Fatalf("%s committed key %s for %s, whose own key is %s", member, got, joiner, want)
		}
		if _, err := c.CallAs(joiner, member, transport.ChannelControl, probe); !handlerRan(err) {
			t.Fatalf("%s refused %s after its row committed, with no restart in between: %v", member, joiner, err)
		}
	}

	// Another key under the joiner's name: every member's TLS layer is told to let it through
	// (NewRogue pins it), so only the committed row can refuse it.
	impostor := c.NewRogue(joiner, false)
	for _, member := range members {
		if _, err := impostor.Call(member, transport.ChannelControl, probe); handlerRan(err) {
			t.Fatalf("%s served a key that is not the one committed for %s (answer: %v)", member, joiner, err)
		}
	}
}

// TestTheTrustTableSurvivesAFounderRestartWithNoLocalState: [admission spec S2a: the keys come
// from the log, not from a founder file. The founder is stopped and started again; no node is
// configured with any peer key. It still believes every member, the one that
// joined after it started included, because the rows it replays carry their keys; and it still
// refuses a key no row names]. Red while a restarted node believes only its configured keys.
func TestTheTrustTableSurvivesAFounderRestartWithNoLocalState(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	const founder = "n1"
	leader := c.AwaitLeader(10 * time.Second)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false); err != nil {
		t.Fatalf("join: %v", err)
	}
	c.AwaitConverged(30 * time.Second)

	c.Kill(founder)
	c.Restart(founder)
	c.AwaitLeader(20 * time.Second)
	c.AwaitConverged(30 * time.Second)

	probe := controlProbe(t)
	for _, member := range c.Running() {
		if member == founder {
			continue
		}
		want, _ := c.Node(member).KeyOf(member)
		c.Await(founder+" to hold "+member+"'s key from its log", 20*time.Second, func() bool {
			got, known := c.Node(founder).KeyOf(member)
			return known && got == want
		})
		if _, err := c.CallAs(member, founder, transport.ChannelControl, probe); !handlerRan(err) {
			t.Fatalf("the restarted founder, started with no peer key, refused member %s: %v", member, err)
		}
		if _, err := c.CallAs(founder, member, transport.ChannelControl, probe); !handlerRan(err) {
			t.Fatalf("the restarted founder, started with no peer key, could not verify member %s: %v", member, err)
		}
	}
	if _, known := c.Node(founder).KeyOf("ghost"); known {
		t.Fatal("the restarted founder holds a key for a node no row names")
	}
	if _, err := c.NewRogue("ghost", false).Call(founder, transport.ChannelControl, probe); handlerRan(err) {
		t.Fatalf("the restarted founder served a key no row names (answer: %v)", err)
	}
	// The cluster still commits with the founder back: a membership fact every node agrees on.
	state := c.AwaitConverged(30 * time.Second)
	if len(state.Members) != 4 || state.AnchorKeyID() == "" {
		t.Fatalf("after the restart the cluster holds %d members and anchor %q", len(state.Members), state.AnchorKeyID())
	}
}

// TestAJoinIsHeldToTheKeyIDTheOperatorGave: [owner ruling 2026-11-23, join --key-id: the join dials
// the newcomer under no key, so the key id the operator copied from the newcomer's start-up line is
// the one check that the node at the address is the one meant. A join without it is refused and
// says to run it with that key id; a join whose key id is not the key the node answers with is
// refused naming both; neither commits anything. The right key id joins]. Red while a join commits
// whatever key answers at the address.
func TestAJoinIsHeldToTheKeyIDTheOperatorGave(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	leader := c.AwaitLeader(10 * time.Second)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	refused := func(what, keyID string, want ...string) {
		t.Helper()
		_, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), keyID, false)
		if err == nil {
			t.Fatalf("a join %s was not refused", what)
		}
		for _, text := range want {
			if !strings.Contains(err.Error(), text) {
				t.Errorf("the refusal of a join %s does not say %q: %v", what, text, err)
			}
		}
		if _, member := memberOf(c.Node(leader).State(), joiner); member {
			t.Fatalf("a join %s committed a row for %s", what, joiner)
		}
	}
	refused("without --key-id", "", "needs --key-id", "start-up line", "Nothing was changed")
	wrong := c.KeyID("n1")
	refused("under another node's key id", wrong, wrong, c.KeyID(joiner), "Nothing was changed")
	// S4-f: the dial is held to the named key, so the node there was sent nothing, the ledger
	// included: had it been pushed, the joiner would now believe the leader's key.
	if key, known := c.Node(joiner).KeyOf(leader); known {
		t.Fatalf("the node under another key was sent the ledger: it holds %s for %s", key, leader)
	}
	if _, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false); err != nil {
		t.Fatalf("a join under the newcomer's own key id: %v", err)
	}
}

// TestAMemberDownAcrossAJoinIsReachedByTheNewLeader: [admission spec 3.2 and 4.5, the D-2 report's
// unreachable member: a member that was down while a node joined, and that node then leads, has
// no row for the leader on its disk, so it refuses every connection the leader makes and is never
// caught up. The leader pushes it the cluster's ledger on the identity channel; the member replays
// it against its own genesis record's anchor, then believes the leader and catches up]. Red while
// a returning member believes only its own disk.
func TestAMemberDownAcrossAJoinIsReachedByTheNewLeader(t *testing.T) {
	c := harness.NewCluster(t, 4, harness.Options{Late: 1, Voters: 5})
	const victim = "n4"
	c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(30 * time.Second)
	c.Kill(victim)
	leader := c.AwaitLeader(10 * time.Second)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false); err != nil {
		t.Fatalf("join: %v", err)
	}
	c.Await(joiner+" to be active", 60*time.Second, func() bool {
		row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), joiner)
		return ok && row.State == cluster.MemberActive
	})
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).Promote(ctx, joiner); err != nil {
		t.Fatalf("promote: %v", err)
	}
	// The joiner must lead: the victim knows every other member's key from its own log.
	for attempt := 0; ; attempt++ {
		leader = c.AwaitLeader(10 * time.Second)
		if leader == joiner {
			break
		}
		if attempt == 12 {
			t.Fatalf("%s never became the leader in %d elections", joiner, attempt)
		}
		c.Kill(leader)
		c.AwaitLeader(10 * time.Second)
		c.Restart(leader)
	}
	if _, known := c.Node(joiner).KeyOf(victim); !known {
		t.Fatalf("the leader %s holds no key for %s", joiner, victim)
	}

	c.RestartUnsynced(victim)
	c.Await(victim+" to be reached by "+joiner+" and to apply its row", 60*time.Second, func() bool {
		_, has := memberOf(c.Node(victim).State(), joiner)
		return has
	})
	c.AwaitConverged(60 * time.Second)
}
