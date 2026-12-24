package harness_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAStoredWaitDoesNotShortenTheNextOutage is the cluster case of BUG-1290. n3 waits for
// n1 and stops. n1 comes back, acknowledges writes alone in a database n3 never saw, and goes down
// again. n3 starts from a Raft snapshot of the first outage and reaches no leader, so its own state is
// loaded and its pairs wait for n1 on it before anyone has told it more. The time it waited in the first outage must not be charged to the second:
// the writes n1 acknowledged in between would be given up that much before dead_ms.
// [BREAK: Handoff.judgeWaitsLocked does not wait for waitsGrantorSeq]
func TestAStoredWaitDoesNotShortenTheNextOutage(t *testing.T) {
	const laterDB, laterBucket = "later", "orders"
	s := newOwedScene(t, owedShape{owner: "n3", seed: "sw"})
	c := s.c
	s.requireHeldWhileDown(t)
	firstDowns := len(s.standInDowns())

	s.l.Fault("snapshot and kill " + s.away + ", heal " + s.standIn)
	if err := c.Node(s.away).TakeRaftSnapshot(); err != nil {
		t.Fatalf("SCENARIO NOT REACHED: %v", err)
	}
	stoppedAt := c.Node(s.away).State().StateSeq
	c.Kill(s.away)
	c.Heal()
	up := []string{s.standIn, "n2"}
	s.activate(t, s.standIn, up...)
	for _, id := range up {
		h3AwaitMember(t, c, id, s.standIn, cluster.MemberActive, owedCommitBudget)
		h3AwaitMember(t, c, id, s.away, cluster.MemberDown, owedCommitBudget)
	}
	c.AwaitLeasesOn(up, 30*time.Second)

	leader := func() *wire.Node {
		for _, id := range up {
			if c.Node(id).IsLeader() {
				return c.Node(id)
			}
		}
		return c.Node("n2")
	}
	c.Await("a database made while "+s.away+" is down", 60*time.Second, func() bool {
		_, createErr := leader().CreateDatabaseRF(proofCtx(t), laterDB, 2)
		for _, id := range up {
			if !slices.ContainsFunc(c.Node(id).State().Databases, func(db cluster.Database) bool { return db.Name == laterDB }) {
				t.Logf("%s does not show %s yet; the last create answered %v", id, laterDB, createErr)
				return false
			}
		}
		return true
	})
	c.Await("a bucket in it", 60*time.Second, func() bool {
		_, err := c.Node("n2").CreateBucket(proofCtx(t), laterDB, laterBucket, wire.Field{Name: "name", Type: "string"})
		if err != nil {
			t.Logf("creating %s: %v (asked again)", laterBucket, err)
		}
		return err == nil
	})
	var alone []string
	next := 0
	c.Await("three writes "+s.standIn+" acknowledged alone", 60*time.Second, func() bool {
		id := fmt.Sprintf("later-%d", next)
		next++
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		got, err := c.Node(s.standIn).Upsert(ctx, laterDB, laterBucket, docOf(id, "alone"))
		if err == nil && got.Outcome == machine.OutcomeAppliedDegraded && got.CopiesConfirmed == 1 && got.ServedBy == s.standIn {
			alone = append(alone, id)
		}
		return len(alone) == 3
	})
	// The hold waits only for a member whose committed bit says it holds the pair.
	c.Await(s.standIn+"'s SEEDED bit for each of them to be committed on n2", 30*time.Second, func() bool {
		state := c.Node("n2").State()
		at := slices.IndexFunc(state.Databases, func(db cluster.Database) bool { return db.Name == laterDB })
		return !slices.ContainsFunc(alone, func(id string) bool {
			slot, err := wire.PlacementOf(laterDB, laterBucket, id)
			if err != nil {
				t.Fatal(err)
			}
			return !bug0842HasBit(state, s.standIn, uint64(state.Databases[at].ID), slot)
		})
	})

	s.l.Fault("partition every member, restart " + s.away + " from its old state")
	c.Partition([]string{s.standIn}, []string{"n2"}, []string{s.away})
	restartedAt := time.Now()
	c.RestartUnsynced(s.away)
	c.Await(s.away+", which reaches no leader, to hold the first outage's pairs for "+s.standIn, 60*time.Second, func() bool {
		for _, id := range s.short {
			_ = s.refusal(t, id)
		}
		return owedCatchUp(t, c, s.away).WaitingFor == s.standIn
	})
	if now := c.Node(s.away).State().StateSeq; now != stoppedAt {
		t.Fatalf("SCENARIO NOT REACHED: %s is at state_seq %d with no leader in reach, and stopped at %d", s.away, now, stoppedAt)
	}
	s.l.Fault("join " + s.away + " to n2")
	c.Heal()
	s.cut()
	s.activate(t, s.away, "n2", s.away)
	c.Await(s.standIn+" to be committed down a second time", owedCommitBudget, func() bool {
		return len(s.standInDowns()) > firstDowns && h3MemberIs(c, s.away, s.standIn, cluster.MemberDown, 50*time.Millisecond) &&
			h3MemberIs(c, s.away, s.away, cluster.MemberActive, 50*time.Millisecond)
	})
	if now := c.Node(s.away).State().StateSeq; now <= stoppedAt {
		t.Fatalf("SCENARIO NOT REACHED: %s is at state_seq %d and stopped at %d", s.away, now, stoppedAt)
	}
	c.Await(s.away+" to refuse what "+s.standIn+" acknowledged alone, because it waits for it", 60*time.Second, func() bool {
		for _, id := range alone {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := c.Node(s.away).Get(ctx, laterDB, laterBucket, id)
			cancel()
			if h3DocumentNotFound(err) {
				t.Fatalf("DATA LOSS: %s answered NOT_FOUND for %s, which %s acknowledged alone: %v", s.away, id, s.standIn, err)
			}
			if err == nil || !strings.Contains(err.Error(), "waits for "+s.standIn+", which is down") {
				return false
			}
		}
		return true
	})
	// The wait for the second outage began no earlier than this process. Taken over from the first, it
	// also carries what the record held and the minute a restart is charged.
	left := time.Duration(owedCatchUp(t, c, s.away).WaitingLeftMS) * time.Millisecond
	least := time.Duration(harness.P0["dead_ms"])*time.Millisecond - time.Since(restartedAt) - time.Second
	if left < least {
		t.Errorf("%s gives up %s in %s, want no sooner than %s: the first outage's wait was charged to the second", s.away, s.standIn, left, least)
	}

	s.heal(t)
	for _, id := range alone {
		c.Await(id+" to be served by "+s.away, 60*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := c.Node(s.away).Get(ctx, laterDB, laterBucket, id)
			if h3DocumentNotFound(err) {
				t.Fatalf("DATA LOSS: %s answered NOT_FOUND for %s after %s came back: %v", s.away, id, s.standIn, err)
			}
			return err == nil
		})
	}
	s.finish(t)
}
