package harness_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// lateRaftAnswer is how late the test makes every Raft request of the leader reach its followers,
// and so every answer reach the leader. The earlier defaults (200/200/100) depose a leader whose
// answer is 60 to 80 ms late; the defaults, 400/400/300, ride out 220 ms, and 120 ms is under the
// answer bound X of 400 ms, so no answer is discarded.
const (
	lateRaftAnswer       = 120 * time.Millisecond
	lateRaftAnswerWindow = 3 * time.Second
)

// TestALoadedLeaderKeepsItsLeadershipAndEveryLeaseThroughLateRaftAnswers: [BUG-1127: three voters, RF 3, the
// product's Raft timings, writers on every member, and the leader's Raft requests to both followers delayed 120
// ms for 3 s. At 200/200/100 the leader stepped down "failed to contact quorum of nodes" and every member's
// lease lapsed; at the defaults (400/400/300) no node may lose the first leader, no lease may lapse and no
// write may fail, whatever the refusal (BUG-1260: with every lease held, a third of the writes were refused
// NO_QUORUM because a quorum round took two late answers)]. BREAK: set raft_leader_lease_ms back to 100 in
// config.DefaultClusterConfig.
func TestALoadedLeaderKeepsItsLeadershipAndEveryLeaseThroughLateRaftAnswers(t *testing.T) {
	c := ledgerSetup(t, 3, harness.Options{Timings: harness.P0, ProductRaftTimings: true, CaptureLog: true})
	leader := c.AwaitLeader(10 * time.Second)

	stop := make(chan struct{})
	var writers sync.WaitGroup
	var mu sync.Mutex
	var lapsed, failed []string
	acked := 0
	for _, via := range c.IDs() {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("s1-%s-%d", via, i)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err := c.Node(via).Insert(ctx, proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "late"}, {Key: "seq", Value: int64(i)}})
				cancel()
				var refusal *cluster.Error
				mu.Lock()
				switch {
				case err == nil:
					acked++
				case errors.As(err, &refusal) && refusal.Code == cluster.CodeLeaseLapsed:
					lapsed = append(lapsed, fmt.Sprintf("%s through %s", id, via))
				default:
					failed = append(failed, fmt.Sprintf("%s through %s: %v", id, via, err))
				}
				mu.Unlock()
			}
		}()
	}

	for _, id := range c.IDs() {
		if id != leader {
			c.DelayChannel(leader, id, transport.ChannelRaft, lateRaftAnswer)
		}
	}
	var lost []string
	// sleep-lint:allow the sample interval across the window the injected delay lasts; nothing to wait on
	for end := time.Now().Add(lateRaftAnswerWindow); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		for _, id := range c.IDs() {
			node := c.Node(id)
			if got := node.LeaderID(); got != leader {
				lost = append(lost, fmt.Sprintf("%s sees leader %q", id, got))
			}
			if !node.LeaseValid() {
				lost = append(lost, fmt.Sprintf("%s's lease is not valid", id))
			}
		}
	}
	close(stop)
	writers.Wait()
	c.Heal()

	if len(lost) > 0 {
		t.Errorf("with every Raft answer %v late the cluster lost its leader %s or a lease, %d times: %v", lateRaftAnswer, leader, len(lost), lost[:min(len(lost), 6)])
	}
	if len(lapsed) > 0 {
		t.Errorf("%d writes were refused LEASE_LAPSED with every Raft answer %v late: %v", len(lapsed), lateRaftAnswer, lapsed[:min(len(lapsed), 6)])
	}
	if len(failed) > 0 {
		t.Errorf("%d writes failed and %d were acknowledged with every Raft answer %v late: %v", len(failed), acked, lateRaftAnswer, failed[:min(len(failed), 3)])
	}
	if acked == 0 {
		t.Errorf("no write was acknowledged with every Raft answer %v late", lateRaftAnswer)
	}
	for _, line := range c.LogLines() {
		if strings.Contains(line, "stepping down") {
			t.Errorf("a Raft log line shows a step-down: %s", line)
		}
	}
}

// The failover bounds of F1. Literals, not functions of the configured heartbeat: 1350 ms is 3
// x 400 + 150, the no-split maximum at rung C (400/400/300) plus one and a half lease
// heartbeats; the measured maximum at 400/400/300 was 1175 ms. The served bound is that plus
// two lease heartbeats. A slower timer must turn F1 red and be a decision: 1050 and 1250 ms
// turn red at these defaults.
const (
	failoverNewLeader = 1350 * time.Millisecond
	failoverServed    = 1550 * time.Millisecond
	failoverKills     = 5
	// failoverWindow is how long after each kill the survivors write and are sampled: twice the
	// served bound, so a refusal that runs past the bound is seen.
	failoverWindow = 2 * failoverServed
)

// TestThreeVotersALeaderKillIsServedAgainWithinTheElectionBound: [three voters, RF 3, the product's Raft
// timings. Five times the leader's process is killed; a new leader must exist within 1350 ms, each
// survivor's last refused write to a pair it owns must come within 1550 ms and be followed by an
// acknowledged one, and no survivor's lease may lapse]. A guard, in the fault-matrix tier: the name matches
// the fault runs of TestThreeVoters.*. BREAK: set failoverNewLeader and failoverServed back to rung A's
// 1050 and 1250 ms.
func TestThreeVotersALeaderKillIsServedAgainWithinTheElectionBound(t *testing.T) {
	h3Gate(t)
	// P0 with probe_failures 1000 (and the failover_ms that needs), as Options.NoDetection commits: a killed leader is restarted
	// before detection would mark it down, so each kill starts from the same three active owners.
	profile := maps.Clone(harness.P0)
	profile["probe_failures"], profile["failover_ms"] = 1000, 1000500
	c := ledgerSetup(t, 3, withLogPass(harness.Options{Timings: profile, ProductRaftTimings: true}))
	var slowestLeader, slowestServed time.Duration
	var kills []f1Kill
	for kill := range failoverKills {
		dead := c.AwaitLeader(10 * time.Second)
		c.AwaitLeases(30 * time.Second)
		var survivors []string
		owned := map[string]string{}
		for _, id := range c.Running() {
			if id != dead {
				survivors = append(survivors, id)
				owned[id] = h3Owned(t, c, id, 1, fmt.Sprintf("f1-%d-%s", kill, id), "")[0]
				// A restarted node proves each pair at its first use, and with a copy dead the proof
				// waits for it (the restart hold). Using the pair before the kill measures the
				// election, not that hold.
				failoverUpsertAcked(t, c, id, owned[id], 30*time.Second)
			}
		}
		c.Kill(dead)
		killedAt := time.Now()

		// Each survivor writes for the whole window: its lease is valid at the kill, so its first
		// write is acknowledged at once, and it starts refusing only when the quorum age runs out.
		// What is bounded is its last refusal, and it must be served again after it.
		lastRefused := make(map[string]time.Duration, len(survivors))
		lastServed := make(map[string]time.Duration, len(survivors))
		refused := make(map[string]error, len(survivors))
		stop := make(chan struct{})
		var mu sync.Mutex
		var writers sync.WaitGroup
		for _, id := range survivors {
			writers.Add(1)
			go func() {
				defer writers.Done()
				for try := 0; ; try++ {
					select {
					case <-stop:
						return
					default:
					}
					err := failoverUpsert(c, id, owned[id], int64(try))
					at := time.Since(killedAt)
					mu.Lock()
					if err != nil {
						lastRefused[id], refused[id] = at, err
					} else {
						lastServed[id] = at
					}
					mu.Unlock()
					// sleep-lint:allow the write interval across the sampled window; the stop channel ends the loop
					time.Sleep(20 * time.Millisecond)
				}
			}()
		}

		var newLeaderAfter time.Duration
		var lapsed []string
		// sleep-lint:allow the sample interval of the leader and lease state; the loop header carries the deadline
		for ; time.Since(killedAt) < failoverWindow; time.Sleep(5 * time.Millisecond) {
			for _, id := range survivors {
				node := c.Node(id)
				if newLeaderAfter == 0 {
					if leader := node.LeaderID(); leader != "" && leader != dead {
						newLeaderAfter = time.Since(killedAt)
					}
				}
				if !node.LeaseValid() {
					lapsed = append(lapsed, fmt.Sprintf("%s at %v", id, time.Since(killedAt).Round(time.Millisecond)))
				}
			}
		}
		close(stop)
		writers.Wait()

		measured := f1Kill{n: kill, dead: dead, election: newLeaderAfter, lapsed: lapsed}
		for _, id := range survivors {
			measured.survivors = append(measured.survivors, f1Survivor{id: id, lastRefused: lastRefused[id], lastServed: lastServed[id], refusal: refused[id]})
			slowestServed = max(slowestServed, lastRefused[id])
		}
		kills = append(kills, measured)
		if measured.splitVote() {
			t.Logf("kill %d of %s: split vote (election %v over %v), bounds excused", kill, dead, newLeaderAfter, failoverNewLeader)
		}
		slowestLeader = max(slowestLeader, newLeaderAfter)
		t.Logf("kill %d of %s: new leader after %v, last refusal per survivor %v", kill, dead, newLeaderAfter.Round(time.Millisecond), lastRefused)
		c.Restart(dead)
		c.AwaitConverged(30 * time.Second)
		c.AwaitLeases(30 * time.Second)
		c.AwaitSeedPassesCurrent(30 * time.Second)
	}
	for _, failure := range f1Judge(kills) {
		t.Error(failure)
	}
	t.Logf("F1: slowest new leader %v, latest last refusal %v, over %d kills", slowestLeader.Round(time.Millisecond), slowestServed.Round(time.Millisecond), failoverKills)
}

// failoverUpsert writes the document id through via, with seq as its sequence number. An upsert
// of one id may be sent again after any answer.
func failoverUpsert(c *harness.Cluster, via, id string, seq int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), failoverServed)
	defer cancel()
	_, err := c.Node(via).Upsert(ctx, proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "f1"}, {Key: "seq", Value: seq}})
	if err != nil {
		return fmt.Errorf("upserting %s through %s: %w", id, via, err)
	}
	return nil
}

// failoverUpsertAcked sends failoverUpsert until it is acknowledged, failing after the budget.
func failoverUpsertAcked(t *testing.T, c *harness.Cluster, via, id string, budget time.Duration) {
	t.Helper()
	var last error
	// sleep-lint:allow the retry interval of a held pair; the loop header carries the budget
	for deadline := time.Now().Add(budget); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if last = failoverUpsert(c, via, id, -1); last == nil {
			return
		}
	}
	t.Fatalf("%s did not acknowledge a write of %s within %v: %v", via, id, budget, last)
}

// TestALeaderDiscardsARaftAnswerOlderThanItsHeartbeatTimeout: [BUG-1137: OpenRaft must hand the library the
// bounded transport. Three voters at the product's Raft timings; the leader's Raft requests to one follower are
// delayed 450 ms for 2 s, past the 400 ms bound at the rung-C defaults, so the leader must log a discarded
// answer. One follower only, so the leader keeps its majority and nothing else moves]. BREAK: build OpenRaft's
// transport as before the fix (10 s, pipelined, no age check).
func TestALeaderDiscardsARaftAnswerOlderThanItsHeartbeatTimeout(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{ProductRaftTimings: true, CaptureLog: true})
	leader := c.AwaitLeader(10 * time.Second)
	follower := followerOf(t, c)
	c.DelayChannel(leader, follower, transport.ChannelRaft, 450*time.Millisecond)
	c.Await("the leader logs a Raft answer discarded as older than the bound", 2*time.Second, func() bool {
		for _, line := range c.LogLines() {
			if strings.Contains(line, "older than the bound") {
				return true
			}
		}
		return false
	})
	c.Heal()
}

// f1Survivor is what one survivor of an F1 kill saw on the test's own clock.
type f1Survivor struct {
	id                      string
	lastRefused, lastServed time.Duration
	refusal                 error
}

// f1Kill is what one F1 kill measured. election 0 means no new leader was seen.
type f1Kill struct {
	n         int
	dead      string
	election  time.Duration
	survivors []f1Survivor
	lapsed    []string
}

// splitVote reports whether the kill's election took longer than a no-split election can
// (T3s is a figure, not a rule). No leader seen is not a split vote.
func (k f1Kill) splitVote() bool { return k.election > failoverNewLeader }

// f1Judge returns the failures of a run of kills. A kill that elects after a split vote is excused
// its election bound, its served bound and its lease check, as in the leader-kill timings test; it
// must still be served again. Fewer than h6MinNoSplit kills without a split vote is a precondition
// not met.
func f1Judge(kills []f1Kill) []string {
	var failures []string
	noSplit := 0
	for _, kill := range kills {
		split := kill.splitVote()
		if !split {
			noSplit++
		}
		if kill.election == 0 {
			failures = append(failures, fmt.Sprintf("kill %d of %s: no new leader seen", kill.n, kill.dead))
		}
		for _, sv := range kill.survivors {
			if sv.lastServed <= sv.lastRefused || (!split && sv.lastRefused > failoverServed) {
				failures = append(failures, fmt.Sprintf("kill %d of %s: %s refused a write to a pair it owns until %v and was last served at %v, want served again within %v (last refusal: %v)",
					kill.n, kill.dead, sv.id, sv.lastRefused, sv.lastServed, failoverServed, sv.refusal))
			}
		}
		if len(kill.lapsed) > 0 && !split {
			failures = append(failures, fmt.Sprintf("kill %d of %s: a survivor's lease lapsed, %d samples: %v", kill.n, kill.dead, len(kill.lapsed), kill.lapsed[:min(len(kill.lapsed), 6)]))
		}
	}
	if noSplit < h6MinNoSplit {
		failures = append(failures, fmt.Sprintf("precondition not met: %d of %d kills elected with no split vote (within %v); the bounds need %d to be judged", noSplit, len(kills), failoverNewLeader, h6MinNoSplit))
	}
	return failures
}

func f1TestKills(elections ...time.Duration) []f1Kill {
	var kills []f1Kill
	for i, election := range elections {
		kills = append(kills, f1Kill{n: i, dead: "n1", election: election, survivors: []f1Survivor{
			{id: "n2", lastRefused: election + 300*time.Millisecond, lastServed: election + 400*time.Millisecond},
		}})
	}
	return kills
}

// TestF1JudgeExcusesASplitVoteKill pins BUG-1169: one kill that elects after a split vote (1.55 s)
// among four within 1.0 s passes, and three split votes fail as a precondition not met.
func TestF1JudgeExcusesASplitVoteKill(t *testing.T) {
	ms := time.Millisecond
	if failures := f1Judge(f1TestKills(900*ms, 1550*ms, 800*ms, 950*ms, 1000*ms)); len(failures) > 0 {
		t.Errorf("one split vote among five kills failed: %v", failures)
	}
	failures := f1Judge(f1TestKills(900*ms, 1550*ms, 1600*ms, 1500*ms, 1000*ms))
	if len(failures) != 1 || !strings.Contains(failures[0], "precondition not met") {
		t.Errorf("three split votes gave %v, want one precondition-not-met failure", failures)
	}
	if failures := f1Judge(f1TestKills(0, 900*ms, 900*ms, 900*ms, 900*ms)); len(failures) == 0 {
		t.Error("a kill with no new leader seen passed")
	}
}
