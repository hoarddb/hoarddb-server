package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestASlowSupervisorStepAcrossAnEpochMoveDoesNotStopANodeServing is the BUG-0808 variant the
// activation rule must keep green (the rev 3 review's finding 1). Four members; the three healthy
// ones have slow supervisor steps, so their lease settings lag the state their state machines
// applied, and the fourth is stopped, so the leader commits it down: an epoch move during the slow
// steps. The healthy nodes' own rows do not change, so the rule leaves their renewals alone. [GUARD]
//
// One healthy follower's supervisor is held at a gate, entered before the stop and opened only
// after the epoch moved and a watch window passed, so its settings are certain to predate the move
// for the whole window: with a fixed delay alone, how long they lag depends on where the step was
// when the move applied, and the guard would catch the broad rule only by chance. The other two
// take renewalEpochSlowStep per step; their reports mark the stopped member down.
//
// An epoch move voids a held lease at the next serve check until the next renewal names the new
// epoch (machine.LapseEpoch, the serve check's epoch rule), so a node may be without a lease for
// up to one round. What the test refuses is a longer gap: rev 3's broad form, a round on settings
// from before the latest epoch move renews nothing, keeps the gated follower without a lease until
// its gate opens. The quorum is never lost, and once the gate opens an insert through each healthy
// node succeeds.
func TestASlowSupervisorStepAcrossAnEpochMoveDoesNotStopANodeServing(t *testing.T) {
	const (
		renewalEpochSlowStep = 2500 * time.Millisecond
		allowedGap           = 2 * renewalHeartbeatMs * time.Millisecond
		watch                = 2 * time.Second
	)
	c := renewalClusterOfFour(t)
	leader := c.AwaitLeader(10 * time.Second)
	var victim, gated string
	healthy := []string{leader}
	for _, id := range c.IDs() {
		switch {
		case id == leader:
		case victim == "":
			victim = id
		case gated == "":
			gated = id
			healthy = append(healthy, id)
		default:
			healthy = append(healthy, id)
			c.SlowSupervisor(id, renewalEpochSlowStep)
		}
	}
	c.SlowSupervisor(leader, renewalEpochSlowStep)
	epochBefore := c.Node(leader).State().Epoch
	entered, release := c.GateSupervisor(gated)
	defer release()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s's supervisor did not reach the gate within 10 s", gated)
	}
	settingsAtStop := c.Node(gated).LeaseSettingsSeq()
	c.Kill(victim)
	var movedAt time.Time
	lapsedSince := map[string]time.Time{}
	longest := map[string]time.Duration{}
	deadline := time.Now().Add(20 * time.Second)
	for sample := 0; time.Now().Before(deadline) && (movedAt.IsZero() || time.Since(movedAt) < watch); sample++ {
		now := time.Now()
		for _, id := range healthy {
			node := c.Node(id)
			if node.QuorumLost() {
				t.Fatalf("sample %d: %s lost its quorum across the epoch move with only its supervisor steps slow (background: %v)", sample, id, c.BackgroundErrors())
			}
			if node.LeaseValid() {
				delete(lapsedSince, id)
				continue
			}
			since, open := lapsedSince[id]
			if !open {
				lapsedSince[id] = now
				continue
			}
			longest[id] = max(longest[id], now.Sub(since))
			if now.Sub(since) > allowedGap {
				t.Fatalf("sample %d: %s has been without a lease for %v across the epoch move with only its supervisor steps slow, over the %v one round allows (epoch moved %v; background: %v)",
					sample, id, now.Sub(since), allowedGap, !movedAt.IsZero(), c.BackgroundErrors())
			}
		}
		if movedAt.IsZero() {
			state := c.Node(gated).State()
			if state.Epoch > epochBefore && memberIs(state, victim, cluster.MemberDown) {
				movedAt = now
			}
		}
		// sleep-lint:allow poll pacing inside a 20 s deadline loop
		time.Sleep(10 * time.Millisecond)
	}
	if movedAt.IsZero() {
		t.Fatalf("precondition not met: %s's state machine did not apply %s marked down, and the epoch did not move past %d, within 20 s of the stop",
			gated, victim, epochBefore)
	}
	if settings := c.Node(gated).LeaseSettingsSeq(); settings != settingsAtStop {
		t.Fatalf("precondition not met: %s's lease settings moved from %d to %d with its supervisor gated", gated, settingsAtStop, settings)
	}
	// The gated node's pairs wait for its supervisor to feed the handoff the new epoch, and refuse
	// with "its pair is held while a handoff or a replay finishes" until then: that is the
	// handoff's rule, not the lease's. The inserts run once the gate is open.
	release()
	for _, id := range healthy {
		docID := "epoch-move-" + id
		c.Await("an insert through "+id+" after the epoch move", 15*time.Second, func() bool {
			_, err := c.Node(id).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: docID}, {Key: "name", Value: "x"}})
			return err == nil
		})
	}
	t.Logf("%s marked down and the epoch moved past %d while %s's settings stayed at %d for %v; longest gap without a lease per healthy node: %v",
		victim, epochBefore, gated, settingsAtStop, watch, longest)
}

// renewalClusterOfFour is renewalClusterWith's ring with a fourth member and detection on:
// proofSetup forms three.
func renewalClusterOfFour(t *testing.T) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, 4, harness.Options{FastDetection: true})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the RF=2 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, leader); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := leader.SetSetting(ctx, "heartbeat_ms", renewalHeartbeatMs); err != nil {
		t.Fatalf("committing heartbeat_ms %d: %v", renewalHeartbeatMs, err)
	}
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	return c
}

// memberIs reports whether member id is in state want in state.
func memberIs(state cluster.ClusterState, id string, want cluster.MemberState) bool {
	for _, member := range state.Members {
		if member.ID == id {
			return member.State == want
		}
	}
	return false
}
