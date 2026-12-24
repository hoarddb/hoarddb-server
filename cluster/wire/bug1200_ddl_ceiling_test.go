package wire_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestBug1200RefusedRoundsUnderSteadyDDL measures what the G1 check costs a healthy ring: three
// nodes take 60 s of bucket alters and creates with writes between them, and every node's own lease
// rounds as leader, their refusals, the longest run of refusals and the handovers are counted. A
// refusal here is a leader whose state machine trails its commit index by one command for a moment.
// The ceiling (the settled limit): no run of 3 refused rounds and no handover. The refused
// share is logged, not asserted: the leader refuses for the length of each bump's apply, so the
// share follows the DDL rate times the apply time, and this test drives DDL back to back. It is a
// measurement, so it does not fail before the fix; a miss is reported with its numbers, never tuned
// away. The quorum bound is 5 heartbeats, so 4 refusals in a row reach it; the ceiling stays
// at a run of 3, and the test logs instead each node's refused peer lease requests (they
// enter no run) and the text of every refused statement. Beside the counts it samples the leader's
// check every millisecond and logs how long each window in which the leader trailed its commit index
// lasted, and which command kinds applied in it, so a refusal share can be compared with the share
// of time the leader was behind.
func TestBug1200RefusedRoundsUnderSteadyDDL(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_FAULT") == "" {
		t.Skip("a fault-matrix row; set HOARDDB_HARNESS_FAULT=1")
	}
	const db = "ddlceiling"
	applies := &appliesSeen{}
	wire.HoldAppliesForTest(applies.note)
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	// A 1 s Raft timeout: an election by timeout on a loaded host would add a new term's barrier
	// window, which is not the cost this measures (it is counted apart, as RefusedBarrier).
	c := harness.NewCluster(t, 3, harness.Options{RaftTimeout: time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(ctx, db, 2); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(ctx, db, "events", wire.Field{Name: "name", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	before := ringCounts(c)
	sampler := &uncoveredSampler{c: c, stop: make(chan struct{})}
	samplerDone := make(chan struct{})
	go func() { defer close(samplerDone); sampler.run() }()

	var alters, creates, writes, refusedStatements int
	refusals := refusalTexts{}
	ids := c.Running()
	end := time.Now().Add(60 * time.Second)
	for step := 0; time.Now().Before(end); step++ {
		through := c.Node(ids[step%len(ids)])
		attempt, cancelAttempt := context.WithTimeout(ctx, 10*time.Second)
		if _, err := through.AlterBucket(attempt, db, "events", wire.AlterChange{Add: []wire.FieldEntry{{Name: fmt.Sprintf("F%d", step), Type: "string"}}}); err != nil {
			refusedStatements++
			refusals.note("alter", err)
		} else {
			alters++
		}
		if step%2 == 0 {
			if _, err := through.CreateBucket(attempt, db, fmt.Sprintf("b%d", step), wire.Field{Name: "name", Type: "string"}); err != nil {
				refusedStatements++
				refusals.note("create bucket", err)
			} else {
				creates++
			}
		}
		for doc := range 5 {
			if _, err := through.Insert(attempt, db, "events", bson.D{{Key: "_id_", Value: fmt.Sprintf("d%d-%d", step, doc)}, {Key: "name", Value: "event"}}); err != nil {
				refusedStatements++
				refusals.note("insert", err)
			} else {
				writes++
			}
		}
		cancelAttempt()
	}
	after := ringCounts(c)
	for _, id := range ids {
		counts := c.Node(id).LeaderStateCountsForTest()
		t.Logf("%s: peer lease requests it refused as leader %d, own rounds %d, refused %d, longest run %d",
			id, counts.GrantRefusals, counts.Rounds, counts.Refused, counts.LongestRun)
	}
	refusals.report(t)
	close(sampler.stop)
	<-samplerDone
	sampler.report(t, applies)
	rounds, refused := after.Rounds-before.Rounds, after.Refused-before.Refused
	refusedBarrier := after.RefusedBarrier - before.RefusedBarrier
	handOvers, grantRefusals := after.HandOvers-before.HandOvers, after.GrantRefusals-before.GrantRefusals
	share := 0.0
	if rounds > 0 {
		share = 100 * float64(refused) / float64(rounds)
	}
	t.Logf("60 s: %d alters, %d bucket creates, %d writes acknowledged, %d statements refused; own rounds as leader %d, refused %d (%.2f%%, %d of them with a new term's barrier unapplied), longest run %d, handovers %d, peer lease requests refused %d",
		alters, creates, writes, refusedStatements, rounds, refused, share, refusedBarrier, after.LongestRun, handOvers, grantRefusals)
	if rounds == 0 {
		t.Fatal("PRECONDITION NOT REACHED: no own lease round was counted")
	}
	if after.LongestRun >= 3 {
		t.Errorf("a run of %d refused rounds, want none of 3", after.LongestRun)
	}
	if handOvers != 0 {
		t.Errorf("%d handovers on a healthy ring, want none", handOvers)
	}
}

// refusalTexts counts the refused statements by statement and error text, so a run says which
// refusals a client saw (a lapsed lease, no quorum, a declaration confirmed by too few copies),
// not only how many. Logged, never asserted (BUG-1200).
type refusalTexts map[string]int

func (r refusalTexts) note(statement string, err error) {
	r[statement+": "+err.Error()]++
}

func (r refusalTexts) report(t *testing.T) {
	t.Helper()
	texts := slices.Sorted(maps.Keys(r))
	for _, text := range texts {
		t.Logf("refused %d times: %s", r[text], text)
	}
}

// ringCounts sums the leader-state counts of every running node; LongestRun is the longest on any.
func ringCounts(c *harness.Cluster) wire.LeaderStateCounts {
	var total wire.LeaderStateCounts
	for _, id := range c.Running() {
		counts := c.Node(id).LeaderStateCountsForTest()
		total.Rounds += counts.Rounds
		total.Refused += counts.Refused
		total.RefusedBarrier += counts.RefusedBarrier
		total.HandOvers += counts.HandOvers
		total.GrantRefusals += counts.GrantRefusals
		total.LongestRun = max(total.LongestRun, counts.LongestRun)
	}
	return total
}

// appliesSeen records each command a node's FSM was about to apply, with when, so the uncovered
// windows can be matched to the commands applied in them.
type appliesSeen struct {
	mu    sync.Mutex
	notes []applyNote
}

type applyNote struct {
	node string
	kind byte
	at   time.Time
}

func (a *appliesSeen) note(node string, kind byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.notes = append(a.notes, applyNote{node: node, kind: kind, at: time.Now()})
}

// kindsIn counts the kinds node began to apply in [from, to].
func (a *appliesSeen) kindsIn(node string, from, to time.Time, into map[byte]int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, seen := range a.notes {
		if seen.node == node && !seen.at.Before(from) && !seen.at.After(to) {
			into[seen.kind]++
		}
	}
}

// uncoveredWindow is one stretch in which the leader's state machine did not cover its commit index:
// from when the sampler first saw it to when the FSM held the missing index.
type uncoveredWindow struct {
	node       string
	start, end time.Time
}

// uncoveredSampler polls the leader's G1 check every millisecond and times each window in which it
// fails, so the share of refused lease rounds can be compared with the share of time the leader is
// behind its own commit index, and the windows matched to the commands applied in them.
type uncoveredSampler struct {
	c                *harness.Cluster
	stop             chan struct{}
	began, ended     time.Time
	windows          []uncoveredWindow
	barrierUnapplied time.Duration
}

func (s *uncoveredSampler) run() {
	s.began = time.Now()
	defer func() { s.ended = time.Now() }()
	for {
		select {
		case <-s.stop:
			return
		case <-time.After(time.Millisecond): // sleep-lint:allow sampling cadence of a measurement; nothing waits on it for state
		}
		for _, id := range s.c.Running() {
			node := s.c.Node(id)
			if !node.IsLeader() {
				continue
			}
			applied, missing := node.LeaderStateMissingForTest()
			if applied {
				break
			}
			start := time.Now()
			if missing == 0 {
				// A new term's barrier is not applied yet: timed apart, as it follows a change of leader.
				for node.IsLeader() {
					if applied, _ := node.LeaderStateMissingForTest(); applied {
						break
					}
					time.Sleep(100 * time.Microsecond) // sleep-lint:allow polling a measurement's end; nothing waits on it for state
				}
				s.barrierUnapplied += time.Since(start)
				break
			}
			for !node.StateCoversForTest(missing) && node.IsLeader() {
				time.Sleep(100 * time.Microsecond) // sleep-lint:allow polling a measurement's end; nothing waits on it for state
			}
			s.windows = append(s.windows, uncoveredWindow{node: id, start: start, end: time.Now()})
			break
		}
	}
}

func (s *uncoveredSampler) report(t *testing.T, applies *appliesSeen) {
	t.Helper()
	var total time.Duration
	durations := make([]time.Duration, 0, len(s.windows))
	kindsAll, kindsLong := map[byte]int{}, map[byte]int{}
	for _, window := range s.windows {
		took := window.end.Sub(window.start)
		total += took
		durations = append(durations, took)
		// The command that opened a window began to apply up to one sampling period before the
		// sampler saw it.
		applies.kindsIn(window.node, window.start.Add(-2*time.Millisecond), window.end, kindsAll)
		if took >= 5*time.Millisecond {
			applies.kindsIn(window.node, window.start.Add(-2*time.Millisecond), window.end, kindsLong)
		}
	}
	slices.Sort(durations)
	at := func(q float64) time.Duration {
		if len(durations) == 0 {
			return 0
		}
		return durations[min(len(durations)-1, int(q*float64(len(durations))))]
	}
	sampled := s.ended.Sub(s.began)
	under := func(bound time.Duration) int {
		n := 0
		for _, d := range durations {
			if d <= bound {
				n++
			}
		}
		return n
	}
	t.Logf("uncovered windows on the leader: %d in %v, %v in all (%.2f%% of the time); p50 %v p90 %v p99 %v max %v; ended within 5 ms %d, 10 ms %d, 20 ms %d, 50 ms %d; time with a new term's barrier unapplied %v",
		len(durations), sampled.Round(time.Second), total.Round(time.Millisecond), 100*float64(total)/float64(sampled),
		at(0.5), at(0.9), at(0.99), at(1), under(5*time.Millisecond), under(10*time.Millisecond), under(20*time.Millisecond), under(50*time.Millisecond), s.barrierUnapplied.Round(time.Millisecond))
	t.Logf("command kinds applied in the windows (kind: count): all %v; windows of 5 ms or more %v", kindsAll, kindsLong)
}
