package harness_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// Leader-kill timings (rev 2 review finding 4; rev 3 review finding 2; the A0a review's ruling on
// the assertion). At the product's Raft timings (H 400 ms) and the default step_down_ms 2000 and
// heartbeat_ms 100, a leader kill costs the election plus G1's delay
// (the new leader's barrier) before the first grant of the new term. The survivors' leases ride it
// out only if that sum is within step_down_ms - 4 x heartbeat_ms = 1600 ms, the budget C1 protects.
//
// The budget holds only for an election with no split vote: one split vote alone can take
// 3H + 2E = 2.0 s (raft-timings spec 5.1, T3s is a figure, not a rule). So the part A0a owns, G1's
// delay, is held to its allowance of one H on every kill, and the sum and the survivors' leases are
// judged only on kills whose election came within failoverNewLeader (3H + 150 = 1350 ms, F1's
// no-split literal at rung C). A longer election is logged as a split vote and excused.

const (
	h6Kills   = 5
	h6Writers = 4
	h6Budget  = 1600 * time.Millisecond
	// h6G1Allowance is G1's allowance: one H at the product's Raft timings.
	h6G1Allowance = 400 * time.Millisecond
	// h6MinNoSplit is how many of the kills must elect with no split vote for the run to judge the
	// budget at all; fewer is a precondition not met, not a pass.
	h6MinNoSplit = 3
)

// h6Kill is what one kill measured, on the test's own clock.
type h6Kill struct {
	victim, elected      string
	killedAt, restartAt  time.Time
	election, firstRenew time.Duration
}

// splitVote reports whether the kill's election took longer than a no-split election can.
func (k h6Kill) splitVote() bool { return k.election > failoverNewLeader }

// h6Lapse is one write a node refused LEASE_LAPSED.
type h6Lapse struct {
	at   time.Time
	via  string
	line string
}

// h6Traffic is the writers' shared state. A restarted node is written through only once it has
// renewed its lease since the restart: before its first grant it refuses LEASE_LAPSED as a node
// that never held a lease, which is not a survivor's lapse.
type h6Traffic struct {
	c           *harness.Cluster
	mu          sync.Mutex
	restartedAt map[string]time.Time
	acked       []string
	lapses      []h6Lapse
}

// restarting records that node id's restart begins now.
func (tr *h6Traffic) restarting(id string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.restartedAt[id] = time.Now()
}

// renewedLocked reports whether node id has renewed a lease since its last restart, forgetting the
// restart once it has.
func (tr *h6Traffic) renewedLocked(id string) bool {
	restarted, waiting := tr.restartedAt[id]
	if !waiting {
		return true
	}
	renewals := tr.c.Renewals(id)
	if len(renewals) == 0 || !renewals[len(renewals)-1].Seen.After(restarted) {
		return false
	}
	delete(tr.restartedAt, id)
	return true
}

// writable lists the running nodes that have renewed a lease since their last restart.
func (tr *h6Traffic) writable() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var nodes []string
	for _, id := range tr.c.Running() {
		if tr.renewedLocked(id) {
			nodes = append(nodes, id)
		}
	}
	return nodes
}

// write inserts one document through node via and records the outcome.
func (tr *h6Traffic) write(via, id string) {
	node, up := tr.c.NodeIfRunning(via)
	if !up {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := node.Insert(ctx, proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "h6"}})
	var refusal *cluster.Error
	tr.mu.Lock()
	defer tr.mu.Unlock()
	switch {
	case err == nil:
		tr.acked = append(tr.acked, id)
	case errors.As(err, &refusal) && refusal.Code == cluster.CodeLeaseLapsed && tr.renewedLocked(via):
		// A node chosen before a kill and restart can answer as the restarted node before its first
		// grant; renewedLocked leaves that refusal out, as writable would have.
		tr.lapses = append(tr.lapses, h6Lapse{at: time.Now(), via: via, line: fmt.Sprintf("%s via %s: %v", id, via, err)})
	}
}

// TestALeaderKillAtProductionRaftTimingsLapsesNoSurvivor kills the leader five times under four
// writers. Per kill it logs the election time (the kill to the first survivor reporting itself leader,
// an upper bound on the Raft observer's last-heartbeat-to-election figure) and G1's delay (the election
// to the new leader's first renewal of the new term, its own round, which G1 holds until the barrier
// applies). It asserts G1's delay is within one H on every kill; on each kill with no split vote, that
// the sum is within 1600 ms and no write through a survivor in that kill's window is refused
// LEASE_LAPSED; and that at least three kills had no split vote. Every acknowledged write is
// readable at the end. Timing assertions run in the non-race build only.
func TestALeaderKillAtProductionRaftTimingsLapsesNoSurvivor(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_FAULT") == "" {
		t.Skip("a fault-table row; set HOARDDB_HARNESS_FAULT=1")
	}
	// P0's detection (2,500 ms) is the spec's: each victim is restarted before it would be committed
	// down, so no epoch moves and every lapse a survivor shows is the kill's.
	c := proofSetup(t, harness.Options{ProductRaftTimings: true, Timings: harness.P0})
	c.AwaitLeases(30 * time.Second)

	traffic := &h6Traffic{c: c, restartedAt: map[string]time.Time{}}
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for writer := range h6Writers {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if nodes := traffic.writable(); len(nodes) > 0 {
					traffic.write(nodes[(writer+n)%len(nodes)], fmt.Sprintf("h6-%d-%d", writer, n))
				}
				time.Sleep(10 * time.Millisecond) // sleep-lint:allow writer cadence under the kills
			}
		}()
	}

	var kills []h6Kill
	for range h6Kills {
		kills = append(kills, h6KillLeader(t, c, traffic))
	}
	close(stop)
	writers.Wait()

	for i, kill := range kills {
		verdict := "no split vote"
		if kill.splitVote() {
			verdict = fmt.Sprintf("split vote (election over %v), budget and lapses excused", failoverNewLeader)
		}
		t.Logf("kill %d: %s killed, %s elected after %v, first renewal of the new term %v later; sum %v (budget %v); %s",
			i+1, kill.victim, kill.elected, kill.election, kill.firstRenew, kill.election+kill.firstRenew, h6Budget, verdict)
	}
	if !raceEnabled {
		h6Judge(t, kills, traffic.lapses)
	}
	h6ReadBack(t, c, traffic.acked)
	t.Logf("%d writes acknowledged and read back; %d refused LEASE_LAPSED", len(traffic.acked), len(traffic.lapses))
}

// h6Judge applies the ruled assertion: G1 within its allowance on every kill; the budget and the
// survivors' leases on every kill with no split vote; at least h6MinNoSplit such kills.
func h6Judge(t *testing.T, kills []h6Kill, lapses []h6Lapse) {
	t.Helper()
	noSplit := 0
	for i, kill := range kills {
		if kill.firstRenew > h6G1Allowance {
			t.Errorf("kill %d: G1's delay %v is over its allowance of one H (%v)", i+1, kill.firstRenew, h6G1Allowance)
		}
		if kill.splitVote() {
			continue
		}
		noSplit++
		if sum := kill.election + kill.firstRenew; sum > h6Budget {
			t.Errorf("kill %d: election %v plus G1's delay %v is %v, over the %v budget", i+1, kill.election, kill.firstRenew, sum, h6Budget)
		}
	}
	for _, lapse := range lapses {
		window := h6WindowOf(kills, lapse.at)
		switch {
		case window < 0:
			t.Errorf("a write before the first kill was refused LEASE_LAPSED: %s", lapse.line)
		case lapse.via == kills[window].victim && lapse.at.Before(kills[window].restartAt):
			// The killed process itself, answering after its kill; not a survivor.
		case kills[window].splitVote():
			t.Logf("kill %d (split vote, excused): survivor refused LEASE_LAPSED: %s", window+1, lapse.line)
		default:
			t.Errorf("kill %d: a write through survivor %s was refused LEASE_LAPSED: %s", window+1, lapse.via, lapse.line)
		}
	}
	if noSplit < h6MinNoSplit {
		t.Fatalf("precondition not met: %d of %d kills elected with no split vote (within %v); the budget needs %d to be judged",
			noSplit, len(kills), failoverNewLeader, h6MinNoSplit)
	}
}

// h6WindowOf is the index of the kill whose window holds at: from that kill to the next one. -1 is
// before the first kill.
func h6WindowOf(kills []h6Kill, at time.Time) int {
	window := -1
	for i, kill := range kills {
		if !at.Before(kill.killedAt) {
			window = i
		}
	}
	return window
}

// h6ReadBack reads every acknowledged write.
func h6ReadBack(t *testing.T, c *harness.Cluster, acked []string) {
	t.Helper()
	reader := c.Node(c.AwaitLeader(10 * time.Second))
	for _, id := range acked {
		var lastErr error
		// A read can meet the last restart still settling (an owner not yet reachable); it is asked
		// again for a few seconds, and an acknowledged write that stays unreadable fails the test.
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, lastErr = reader.Get(proofCtx(t), proofDB, proofBucket, id); lastErr == nil || time.Now().After(deadline) {
				break
			}
			time.Sleep(100 * time.Millisecond) // sleep-lint:allow retry cadence while the last restart settles
		}
		if lastErr != nil {
			t.Fatalf("acknowledged write %s is not readable: %v", id, lastErr)
		}
	}
}

// h6KillLeader kills the leader, measures the election and the new leader's first own renewal, then
// restarts the victim and waits for every lease before the next kill.
func h6KillLeader(t *testing.T, c *harness.Cluster, traffic *h6Traffic) h6Kill {
	t.Helper()
	victim := c.AwaitLeader(30 * time.Second)
	killedAt := time.Now()
	c.Kill(victim)
	var elected string
	var electedAt time.Time
	c.Await("a new leader after killing "+victim, 20*time.Second, func() bool {
		for _, id := range c.Running() {
			if c.Node(id).IsLeader() {
				elected, electedAt = id, time.Now()
				return true
			}
		}
		return false
	})
	var renewedAt time.Time
	c.Await(elected+"'s first renewal as leader", 20*time.Second, func() bool {
		for _, renewal := range c.Renewals(elected) {
			if renewal.Own && renewal.Seen.After(electedAt) {
				renewedAt = renewal.Seen
				return true
			}
		}
		return false
	})
	restartAt := time.Now()
	traffic.restarting(victim)
	c.Restart(victim)
	c.AwaitLeases(30 * time.Second)
	return h6Kill{victim: victim, elected: elected, killedAt: killedAt, restartAt: restartAt, election: electedAt.Sub(killedAt), firstRenew: max(renewedAt.Sub(electedAt), 0)}
}
