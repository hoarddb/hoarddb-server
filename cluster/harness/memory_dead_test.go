package harness_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestDeadMemberOfAMemoryDatabaseLeavesAnEmptyPairOnTheNewOwner: [a memory database keeps one copy, so the
// node that dies takes its documents with it. After the member is committed dead the survivors own its
// slots, each as an EMPTY pair that takes writes; the documents on the survivors' slots are untouched, and a
// durable RF 2 database of the same cluster loses nothing]. The victim must own no declaration document of
// the memory database's bucket (bug0934Victim, BUG-0938: a declaration at RF 1 is lost with its holder), so
// the test builds a fresh cluster, as a subtest each, until one has such a follower.
func TestDeadMemberOfAMemoryDatabaseLeavesAnEmptyPairOnTheNewOwner(t *testing.T) {
	const attempts = 8
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon(), WCTimeout: 5 * time.Second})
			// The memory database is created first: bug0934Victim reads the first database's id.
			bug0834Retry(t, "creating the memory database", func(ctx context.Context) error {
				_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseWithStorage(ctx, "cache", 1, "memory")
				return err
			})
			c.AwaitConverged(30 * time.Second)
			bug0834Retry(t, "creating the memory bucket", func(ctx context.Context) error {
				_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, "cache", replaceBucket, wire.Field{Name: "name", Type: "string"})
				return err
			})
			c.AwaitLeases(30 * time.Second)
			memoryIDs := make([]string, 30)
			for i := range memoryIDs {
				memoryIDs[i] = fmt.Sprintf("mem-%d", i)
				replaceInsert(t, c, "cache", memoryIDs[i])
			}
			victim, ok := bug0934Victim(t, c, "cache")
			if !ok {
				t.Skip("no follower is free of the memory bucket's declaration documents in this layout")
			}
			ran = true
			memoryDeadMemberCase(t, c, victim, memoryIDs)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the memory bucket's declaration documents", attempts)
}

func memoryDeadMemberCase(t *testing.T, c *harness.Cluster, victim string, memoryIDs []string) {
	t.Helper()
	durableIDs := replaceSeed(t, c, "plain", 2, 24)
	entry := otherRunning(t, c, victim)
	var onVictim, onSurvivors []string
	for _, id := range memoryIDs {
		owner, _, err := c.Node(entry).Owner(proofCtx(t), "cache", replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if owner == victim {
			onVictim = append(onVictim, id)
		} else {
			onSurvivors = append(onSurvivors, id)
		}
	}
	if len(onVictim) == 0 || len(onSurvivors) == 0 {
		t.Fatalf("SCENARIO NOT REACHED: %d documents on %s and %d on the survivors", len(onVictim), victim, len(onSurvivors))
	}

	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	// Nobody removes the dead member: the survivors rank it out of the table by themselves (see
	// TestADeadMemberIsReReplicatedBeforeAnyRemoval), and the durable database's pairs are made again.
	c.Await("the survivors to hold every pair of the durable database at factor 2", removeDeadWait, func() bool {
		state := c.Node(c.AwaitLeader(10 * time.Second)).State()
		for _, database := range state.Databases {
			if database.Name != "plain" {
				continue
			}
			ready, total := cluster.CopiesReady(state, database)
			return total > 0 && ready == total
		}
		return false
	})
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)

	// The documents of the survivors are where they were; the dead node's are gone, not moved.
	for _, id := range onSurvivors {
		if _, err := c.Node(entry).Get(proofCtx(t), "cache", replaceBucket, id); err != nil {
			t.Errorf("read of %s, which a survivor holds: %v", id, err)
		}
	}
	for _, id := range onVictim {
		owner, _, err := c.Node(entry).Owner(proofCtx(t), "cache", replaceBucket, id)
		if err != nil || owner == victim {
			t.Fatalf("the slot of %s is owned by %q after the removal (%v), want a survivor", id, owner, err)
		}
		if doc, err := c.Node(entry).Get(proofCtx(t), "cache", replaceBucket, id); err == nil {
			t.Errorf("%s of the dead node reads as %v on its new owner %s: the pair is not empty", id, doc, owner)
		}
		memoryInsertAfterRemoval(t, c, entry, id)
	}
	// A pair no request has used yet is proved at its first use and refuses until then, so the
	// count is asked again; the number it answers is checked once, as it stands.
	var count int64
	bug0834Retry(t, "counting the memory bucket", func(ctx context.Context) error {
		var err error
		count, err = c.Node(entry).Count(ctx, wire.CountRequest{Database: "cache", Bucket: replaceBucket})
		return err
	})
	if want := int64(len(memoryIDs)); count != want {
		t.Errorf("Count of the memory bucket = %d after the survivors took the empty pairs and %d writes, want %d", count, len(onVictim), want)
	}

	// No durable database is affected: every document of the RF 2 database has two copies on the survivors.
	removeCopiesAtFactor(t, c, "plain", victim, 2, durableIDs)
	for _, id := range durableIDs {
		if _, err := c.Node(entry).Get(proofCtx(t), "plain", replaceBucket, id); err != nil {
			t.Errorf("read of %s of the durable database: %v", id, err)
		}
	}
	state := c.Node(entry).State()
	if !slices.ContainsFunc(state.Databases, func(db cluster.Database) bool { return db.Name == "cache" }) {
		t.Errorf("the memory database is gone from the catalog after the removal")
	}
}

// memoryInsertAfterRemoval writes id through its new owner, retrying while the cluster settles.
func memoryInsertAfterRemoval(t *testing.T, c *harness.Cluster, entry, id string) {
	t.Helper()
	bug0834Retry(t, "inserting "+id+" into the empty pair", func(ctx context.Context) error {
		owner, _, err := c.Node(entry).Owner(ctx, "cache", replaceBucket, id)
		if err != nil {
			return err
		}
		_, err = c.Node(owner).Insert(ctx, "cache", replaceBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "again " + id}})
		return err
	})
}
