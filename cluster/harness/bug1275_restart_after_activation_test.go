package harness_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// bug1275Probes returns count document ids of database that victim owns, each in a slot of its own,
// so one write per id touches count different pairs of the member.
func bug1275Probes(t *testing.T, c *harness.Cluster, victim, database string, count int) []string {
	t.Helper()
	other := otherRunning(t, c, victim)
	taken := map[uint16]bool{}
	var ids []string
	for i := 0; len(ids) < count; i++ {
		if i > 200_000 {
			t.Fatalf("SCENARIO NOT REACHED: found %d ids in slots %s owns", len(ids), victim)
		}
		id := fmt.Sprintf("probe-%d", i)
		owner, _, err := c.Node(other).Owner(proofCtx(t), database, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		slot, err := wire.PlacementOf(database, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if owner != victim || taken[slot] {
			continue
		}
		taken[slot] = true
		ids = append(ids, id)
	}
	return ids
}

// bug1275Holds is how many pairs of database db each running member holds in a barrier.
func bug1275Holds(c *harness.Cluster, db uint64) string {
	var counts []string
	for _, id := range c.Running() {
		counts = append(counts, fmt.Sprintf("%s=%+v", id, c.Node(id).HandoffHoldCounts(db)))
	}
	return strings.Join(counts, " ")
}

// bug1275Moved says how the ring moved away from epoch, or victim's row from active, on the first
// running member that shows it, and is "" while neither has.
func bug1275Moved(c *harness.Cluster, victim string, epoch int64) string {
	for _, id := range c.Running() {
		state := c.Node(id).State()
		if row, _ := memberOf(state, victim); state.Epoch != epoch || row.State != cluster.MemberActive {
			return fmt.Sprintf("%s has ring epoch %d with %s %v, and the restart left it at epoch %d", id, state.Epoch, victim, row.State, epoch)
		}
	}
	return ""
}

// TestAMemberRestartedAfterItsActivationServesEverySlotItOwns is BUG-1275. A member of a database at one
// copy is replaced and activated: its slots come back from the members that stood in for it, the
// handoff finishes on every member, and the stand-ins delete the copies they no longer hold. The member
// is then restarted, with no other change: it was never committed down, the ring epoch does not move
// and every member is active. Every slot it owns must take a write once its restart hold has run out.
//
// Without the fix the restarted member opens a barrier for every slot it gained at its activation and
// asks the stand-ins of the epoch before for a position. They hold no record of those slots any more,
// which is no evidence, and at one copy nobody else can answer: the pairs stay held, reads and writes
// alike, until the ring epoch next moves. The test that found it,
// TestAKillInsideTheCutLosesNoAcknowledgedWrite, passes only when the failure detector commits the
// restarted member down and it is activated again, which moves the epoch.
func TestAMemberRestartedAfterItsActivationServesEverySlotItOwns(t *testing.T) {
	const attempts, database = 8, "solo"
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			// The default failure detection commits the wiped member down. It is turned off before the
			// restart the test is about.
			c := harness.NewCluster(t, 3, harness.Options{})
			c.AwaitLeader(time.Minute)
			c.AwaitLeases(time.Minute)
			replaceSeed(t, c, database, 1, 40)
			c.AwaitLeader(time.Minute)
			victim, ok := bug0934Victim(t, c, database)
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			db := cutDatabaseID(t, c, victim, database)
			probes := bug1275Probes(t, c, victim, database, 40)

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
				t.Fatalf("replace-node %s --accept-loss: %v", victim, err)
			}
			c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
				counts := c.Node(victim).SeedCounts()
				return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
			})
			c.AwaitLeases(30 * time.Second)
			c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
			c.AwaitConverged(30 * time.Second)

			// The handoff of the activation is over on every member and the stand-ins hold nothing they
			// retired: from here a restart of the member finds no copy of its slots but its own.
			c.Await("the handoff of "+victim+"'s activation to finish on every member and the stand-ins to delete what they retired", 2*time.Minute, func() bool {
				for _, id := range c.Running() {
					if c.Node(id).HandoffHoldCounts(db).Held != 0 || c.Node(id).SeedCounts().Retired != 0 {
						return false
					}
				}
				return true
			})
			for _, id := range probes {
				bug0834Retry(t, "writing "+id+" before the restart", func(ctx context.Context) error {
					_, err := c.Node(victim).Upsert(ctx, database, replaceBucket, docOf(id, "Ada"))
					return err
				})
			}
			// The scenario is a member that is back before the detector gives up on it, so the epoch its
			// restart finds is the one of its activation. On a loaded host the default three seconds
			// run out, during the restart or later in the wait below; the harness activates nobody
			// by itself, so the member would stay down and refuse every write for that reason.
			bug0834Retry(t, "turning the failure detection off", func(ctx context.Context) error {
				return c.Node(c.AwaitLeader(30*time.Second)).SetSetting(ctx, "probe_failures", 1000)
			})
			before := c.AwaitConverged(30 * time.Second)

			c.Kill(victim)
			if err := c.TryRestart(victim); err != nil {
				t.Fatalf("restarting %s: %v", victim, err)
			}
			after := c.AwaitConverged(time.Minute)
			c.AwaitLeader(time.Minute)
			c.AwaitLeases(time.Minute)
			if row, _ := memberOf(after, victim); after.Epoch != before.Epoch || row.State != cluster.MemberActive {
				t.Fatalf("SCENARIO NOT REACHED: the restart of %s moved the ring epoch from %d to %d (it is %v): a new epoch ends every barrier, so this run says nothing", victim, before.Epoch, after.Epoch, row.State)
			}

			// The restart hold of a pair runs out after step_down_ms + heartbeat_ms, a few seconds; the
			// bound here is one for all the probes and far above that.
			// Each condition gives up at the deadline itself, to say what the held pairs wait for;
			// Await's longer bound is only a backstop.
			deadline, backstop := time.Now().Add(90*time.Second), 2*time.Minute
			for _, id := range probes {
				c.Await(victim+" to take a write to "+id+" after its restart", backstop, func() bool {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_, err := c.Node(victim).Upsert(ctx, database, replaceBucket, docOf(id, "Grace"))
					if err == nil {
						return true
					}
					if moved := bug1275Moved(c, victim, after.Epoch); moved != "" {
						t.Fatalf("SCENARIO LOST: %s: a new epoch ends every barrier, so this run says nothing\nthe last refusal: %v\nbarriers held for the database now: %s", moved, err, bug1275Holds(c, db))
					}
					if time.Now().After(deadline) {
						t.Fatalf("%s, in a slot %s owns, took no write within 90 s of the member's restart, with every member active at ring epoch %d and no handoff running before it: %v\nbarriers held for the database now: %s\nwhat the held pairs wait for: %s",
							id, victim, after.Epoch, err, bug1275Holds(c, db), bug1275Shortfall(c))
					}
					return false
				})
			}
			// The probes are a sample. The restarted member opened a hold for every pair it gained, asked
			// for or not, and each of them has to end.
			c.Await("every hold of "+victim+" to end after its restart", backstop, func() bool {
				held := c.Node(victim).HandoffHoldCounts(db)
				if held.Held == 0 {
					return true
				}
				if moved := bug1275Moved(c, victim, after.Epoch); moved != "" {
					t.Fatalf("SCENARIO LOST: %s: a new epoch ends every barrier, so this run says nothing\nbarriers held for the database now: %s", moved, bug1275Holds(c, db))
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d pairs are still held 90 s after the restart of %s: %s\nwhat the held pairs wait for: %s", held.Held, victim, bug1275Holds(c, db), bug1275Shortfall(c))
				}
				return false
			})
			want := map[string]string{}
			for _, id := range probes {
				want[id] = "Grace"
			}
			cutRequireNamed(t, c, victim, database, want)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the bucket's declaration documents; each layout's reason is in its skip line (go test -v)", attempts)
}

// bug1275Shortfall is the first background error that says which answers a held pair still needs,
// "" when none was recorded.
func bug1275Shortfall(c *harness.Cluster) string {
	for _, text := range c.BackgroundErrors() {
		if strings.Contains(text, "needs ready answers") {
			return text
		}
	}
	return ""
}
