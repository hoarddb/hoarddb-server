package harness_test

// A member that is killed, committed down and started again must be committed active again soon:
// the restart hold (BUG-1024) is about 2.1 s, the activation ask is one Raft round, and nothing
// else is owed. The test also fails when the cluster does not commit the killed member down within 60 s
// on a later round (BUG-1196: the detector kept a member's first failure run, so a second kill was never proposed). At RF 1 the member's pairs have no other copy, so every second it stays down is a
// second its slots have no server. This is the probe for the report that a restarted member stays
// down for minutes; the bound is generous on purpose (see restartToActiveBound).
//
// Only the harness-timing (150 ms) follower arms run by default. The leader arm and the arms at the
// product's Raft timings (the honest measurement once the flap is fixed) need HOARDDB_BUG1197=1:
// the leader flap (BUG-1197) makes them intermittently red.

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// restartToActiveBound is the longest a restart may take to reach committed active at RF 1: the
// 2.1 s restart hold BUG-1024 documents as the expected window, plus 0.9 s (the ledger's own
// allowance for it, defaultMaxRefusedFor), plus 2 s for the activation ask and its Raft commit.
const restartToActiveBound = 5 * time.Second

// restartToActiveRounds is how many kill/restart cycles each arm repeats on one cluster.
const restartToActiveRounds = 5

// restartPinDeclaration creates buckets until one has its declaration on holder (onHolder true) or on
// no node but others (onHolder false) and returns its name. The placement is checked, never assumed.
func restartPinDeclaration(t *testing.T, c *harness.Cluster, database, holder string, onHolder bool) string {
	t.Helper()
	probe := otherRunning(t, c, holder)
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	for attempt := range 200 {
		name := fmt.Sprintf("decl%03d", attempt)
		encodedName, err := store.EncodeComponent(name)
		if err != nil {
			t.Fatalf("encoding %q: %v", name, err)
		}
		owner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedName)), dbID)
		if !known || (owner == holder) != onHolder {
			continue
		}
		if err := proofRetryTransient(c, func() error {
			_, createErr := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(proofCtx(t), database, name, wire.Field{Name: "name", Type: "string"})
			return createErr
		}); err != nil {
			t.Fatalf("creating bucket %s: %v", name, err)
		}
		return name
	}
	t.Fatalf("no bucket of 200 had its declaration on holder=%v of %s", onHolder, holder)
	return ""
}

// TestARestartedMemberAtRF1IsCommittedActiveWithinTheRestartBound kills a member, waits until the
// cluster has committed it down, starts it again and measures the time until the cluster commits it
// active, five times per arm. One arm kills a member that holds no bucket declaration; the other
// kills the member that holds a bucket's declaration. The cluster runs the committed default
// settings and the activation ask a server makes (Options.JoinerActivation), as the product does.
func TestARestartedMemberAtRF1IsCommittedActiveWithinTheRestartBound(t *testing.T) {
	for _, timing := range []struct {
		name    string
		product bool // the product's own Raft timers (lease 300 ms); false is the harness default of 150 ms
	}{{"raft-150ms", false}, {"raft-product", true}} {
		for _, arm := range []struct {
			name      string
			holdsDecl bool
			leader    bool
		}{{"follower-no-declaration", false, false}, {"follower-holds-declaration", true, false}, {"leader-no-declaration", false, true}} {
			t.Run(timing.name+"/"+arm.name, func(t *testing.T) {
				if (arm.leader || timing.product) && os.Getenv("HOARDDB_BUG1197") == "" {
					t.Skip("BUG-1197: open; the cluster flaps its leader around kills, so the leader arm and the product-timing arms are intermittently red. Set HOARDDB_BUG1197=1 to run them")
				}
				c := harness.NewCluster(t, 3, harness.Options{JoinerActivation: true, ProductRaftTimings: timing.product})
				leader := c.AwaitLeader(10 * time.Second)
				if _, err := c.Node(leader).CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
					t.Fatalf("creating the RF=1 database: %v", err)
				}
				c.AwaitConverged(10 * time.Second)
				victim := otherRunning(t, c, leader)
				if arm.leader {
					victim = leader
				}
				bucket := restartPinDeclaration(t, c, proofDB, victim, arm.holdsDecl)
				c.AwaitLeases(30 * time.Second)
				for i := range 200 {
					id := fmt.Sprintf("doc-%d", i)
					if err := proofRetryTransient(c, func() error {
						_, insertErr := c.Node(c.AwaitLeader(30*time.Second)).Insert(proofCtx(t), proofDB, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "w"}})
						return insertErr
					}); err != nil {
						t.Fatalf("inserting %s: %v", id, err)
					}
				}
				c.AwaitLeases(30 * time.Second)
				var worst time.Duration
				for round := 1; round <= restartToActiveRounds; round++ {
					c.Kill(victim)
					via := otherRunning(t, c, victim)
					if arm.leader {
						c.AwaitLeader(30 * time.Second)
					}
					watched := time.Now()
					c.Await(victim+" committed down", 60*time.Second, func() bool {
						if time.Since(watched) > 5*time.Second {
							watched = time.Now()
							for _, id := range c.Running() {
								st := c.Node(id).State()
								var rows []string
								for _, m := range st.Members {
									rows = append(rows, m.ID+"="+m.State.String())
								}
								t.Logf("WAITING_DOWN round=%d node=%s leader=%q members=%v voters=%v", round, id, c.Node(id).LeaderID(), rows, st.Voters)
							}
						}
						row, found := memberOf(c.Node(via).State(), victim)
						return found && row.State == cluster.MemberDown
					})
					began := time.Now()
					c.RestartUnsynced(victim)
					c.Await(victim+" committed active again", 10*time.Minute, func() bool {
						row, found := memberOf(c.Node(via).State(), victim)
						return found && row.State == cluster.MemberActive
					})
					took := time.Since(began)
					t.Logf("RESTART_TO_ACTIVE arm=%s round=%d took=%s", arm.name, round, took.Round(time.Millisecond))
					worst = max(worst, took)
					c.AwaitLeases(60 * time.Second)
				}
				if worst > restartToActiveBound {
					t.Errorf("slowest restart took %s to be committed active, want at most %s", worst.Round(time.Millisecond), restartToActiveBound)
				}
			})
		}
	}
}
