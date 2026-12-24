package harness_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestReplaceStandInKilledBeforeCatchUpKeepsWindowWrites: BUG-1194. Replication factor 1. A member is
// wiped and replaced with accept-loss; while it is joining, a stand-in owns its slots and
// acknowledges a write to one of them. The joiner seeded that slot before the write, so the write
// reaches it only through the activation's catch-up from the stand-in's log. The harness cuts the
// data and seed channels from the returning member to the stand-in before the activation, kills the
// stand-in once its record of the slot is retired, restarts it and restores the channels.
//
// What must hold from the activation on: a read of the acknowledged document on the returned member
// is served, or refused while the slot is held. It is never answered "not in" the bucket, and it is
// served once the stand-in is back.
func TestReplaceStandInKilledBeforeCatchUpKeepsWindowWrites(t *testing.T) {
	bug1194Layouts(t, false)
}

// TestReplaceStandInDownBeforeTheActivationKeepsWindowWrites is the other order of BUG-1194: the
// stand-in is killed and committed down while the replaced member is still joining, and the member
// is activated after that. A down member keeps its rank, so the slot goes to no third member: the
// activation hands it to the returned member, whose hold finds the stand-in already down. The
// stand-in's disk still holds the acknowledged write, so the same must hold: refused while the
// stand-in is away, served once it is back, never "not in".
func TestReplaceStandInDownBeforeTheActivationKeepsWindowWrites(t *testing.T) {
	bug1194Layouts(t, true)
}

func bug1194Layouts(t *testing.T, downBeforeActivation bool) {
	for attempt := 1; attempt <= 8; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
			replaceSeed(t, c, "solo", 1, 40)
			victim, ok := bug0934Victim(t, c, "solo")
			if !ok {
				t.Skip("every follower owns a declaration document of the bucket (BUG-0938); the next layout is tried")
			}
			ran = true
			bug1194Leg(t, c, victim, downBeforeActivation)
		})
		if ran {
			return
		}
	}
	t.Fatal("no layout in 8 gave a follower that owns no declaration document of the bucket")
}

func bug1194Leg(t *testing.T, c *harness.Cluster, victim string, downBeforeActivation bool) {
	const database = "solo"
	db := uint64(c.Node(victim).State().Databases[0].ID)
	other := otherRunning(t, c, victim)
	var handed string
	for i := 0; i < 20_000 && handed == ""; i++ {
		id := fmt.Sprintf("rv-%d", i)
		owner, _, err := c.Node(other).Owner(proofCtx(t), database, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if owner == victim {
			handed = id
		}
	}
	if handed == "" {
		t.Fatalf("no document id in 20000 is owned by %s", victim)
	}
	slot, err := wire.PlacementOf(database, replaceBucket, handed)
	if err != nil {
		t.Fatalf("placing %s: %v", handed, err)
	}

	c.Await(victim+" to report its pairs", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == victim && uint64(row.DBID) == db {
				return true
			}
		}
		return false
	})
	wipeAndAwaitDown(t, c, victim)
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
		t.Fatalf("replace-node: %v", err)
	}
	c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
		counts := c.Node(victim).SeedCounts()
		return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
	})
	c.AwaitLeases(30 * time.Second)
	standIn, _, err := c.Node(other).Owner(proofCtx(t), database, replaceBucket, handed)
	if err != nil || standIn == victim {
		t.Fatalf("the scenario was not reached: the stand-in of %s is %q: %v", handed, standIn, err)
	}
	// The window write: acknowledged by the stand-in alone, after the victim seeded the slot.
	for _, name := range []string{"Ada", "Grace"} {
		bug0834Retry(t, "writing "+handed+" through the stand-in", func(ctx context.Context) error {
			_, err := c.Node(standIn).Upsert(ctx, database, replaceBucket, docOf(handed, name))
			return err
		})
	}
	// The cluster knows the stand-in holds the pair from its committed SEEDED bit, which a member
	// reports up to a second and a commit after its record is ready. A stand-in committed down
	// inside that lag is not waited for (the bug file records that window); this test is about
	// the stand-in the cluster knows.
	c.Await("the stand-in's SEEDED bit for the slot to be committed", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == standIn && uint64(row.DBID) == db {
				set, err := machine.Bit(row.Bits, slot)
				return err == nil && set
			}
		}
		return false
	})
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("the scenario was not reached: %s is %v, not joining, after the window write", victim, row.State)
	}
	if state := c.Node(victim).SlotRecordState(slot, db); state != machine.SlotReady {
		t.Fatalf("the scenario was not reached: %s's record of slot %d is %v before the activation, not ready", victim, slot, state)
	}

	// read asks the returned member for the acknowledged document. served reports an answer; the
	// first "not in" answer fails the test; any other refusal is returned.
	var activated time.Time
	read := func() (served bool, refusal error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		doc, err := c.Node(victim).Get(ctx, database, replaceBucket, handed)
		cancel()
		if err == nil {
			t.Logf("%s served %s after the activation: %v", handed, time.Since(activated).Round(time.Millisecond), doc)
			return true, nil
		}
		var coded *cluster.Error
		if (errors.As(err, &coded) && coded.Code == cluster.CodeNotFound) || strings.Contains(err.Error(), "is not in "+database+"."+replaceBucket) {
			standInRecord, onDisk := "not running", "unknown"
			if slices.Contains(c.Running(), standIn) {
				_, held, diskErr := c.Node(standIn).LocalDocument(proofCtx(t), database, replaceBucket, handed)
				standInRecord, onDisk = fmt.Sprint(c.Node(standIn).SlotRecordState(slot, db)), fmt.Sprintf("%v (%v)", held, diskErr)
			}
			t.Fatalf("%s answered that the acknowledged document %s does not exist, %s after the activation (its record of slot %d is %v; stand-in %s's record is %s and the document is on its disk: %s): %v",
				victim, handed, time.Since(activated).Round(time.Millisecond), slot, c.Node(victim).SlotRecordState(slot, db), standIn, standInRecord, onDisk, err)
		}
		return false, err
	}

	if downBeforeActivation {
		c.Kill(standIn)
		c.Await("the stand-in to be committed down", 90*time.Second, func() bool {
			return memberIs(c.Node(c.AwaitLeader(30*time.Second)).State(), standIn, cluster.MemberDown)
		})
		c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
		activated = time.Now()
		// With the stand-in down the slot is held: every read in the next seconds is refused, and
		// none is answered "not in" (read fails the test on that).
		until := activated.Add(8 * time.Second)
		c.Await("the reads with the stand-in down to stay refused", 30*time.Second, func() bool {
			if served, _ := read(); served {
				t.Fatalf("%s served %s while the only member that holds it is down", victim, handed)
			}
			return time.Now().After(until)
		})
		c.Restart(standIn)
	} else {
		c.DropChannel(victim, standIn, transport.ChannelData, 1<<20)
		c.DropChannel(victim, standIn, transport.ChannelSeed, 1<<20)
		c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
		activated = time.Now()
		c.Await("the stand-in's record of the slot to be retired", time.Minute, func() bool {
			return c.Node(standIn).SlotRecordState(slot, db) == machine.SlotRetired
		})
		c.Kill(standIn)
		c.Restart(standIn)
	}
	_, onDisk, diskErr := c.Node(standIn).LocalDocument(proofCtx(t), database, replaceBucket, handed)
	t.Logf("stand-in %s restarted %s after the activation; its record of slot %d is %v; the window write is on its disk: %v (%v)",
		standIn, time.Since(activated).Round(time.Millisecond), slot, c.Node(standIn).SlotRecordState(slot, db), onDisk, diskErr)
	if !downBeforeActivation {
		c.DropChannel(victim, standIn, transport.ChannelData, 0)
		c.DropChannel(victim, standIn, transport.ChannelSeed, 0)
	}

	// Await polls: the read is repeated until it is served, and the first "not in" answer fails the test.
	var last error
	c.Await(handed+" to be served by "+victim+" with the stand-in back (last refusal is logged below)", 120*time.Second, func() bool {
		served, err := read()
		if served {
			return true
		}
		// The detector may have committed the stand-in down while it was away. A server that is
		// back asks the leader to activate it; the harness holds that ask unless
		// Options.JoinerActivation is set, which would also activate the victim before the window
		// write. So the test makes the stand-in's ask for it.
		if leader := c.AwaitLeader(30 * time.Second); memberIs(c.Node(leader).State(), standIn, cluster.MemberDown) {
			activateCtx, cancelActivate := context.WithTimeout(context.Background(), 10*time.Second)
			if err := c.Node(leader).Activate(activateCtx, standIn); err != nil {
				t.Logf("asking %s to activate the returned stand-in %s: %v (asked again)", leader, standIn, err)
			}
			cancelActivate()
		}
		if last == nil || last.Error() != err.Error() {
			t.Logf("%s after the activation the read is refused: %v", time.Since(activated).Round(time.Millisecond), err)
		}
		last = err
		return false
	})
}
