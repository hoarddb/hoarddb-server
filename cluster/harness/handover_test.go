package harness_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// unservedStretch reads id through via every few milliseconds until stop is closed and returns
// the longest time via went without serving a read: from the first refusal of a row to the next
// served read, or to the end when it never served again.
func unservedStretch(c *harness.Cluster, via, id string, stop <-chan struct{}) time.Duration {
	var longest time.Duration
	var refusedSince time.Time
	for {
		select {
		case <-stop:
			if !refusedSince.IsZero() {
				longest = max(longest, time.Since(refusedSince))
			}
			return longest
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.Node(via).Get(ctx, proofDB, proofBucket, id)
		cancel()
		now := time.Now()
		switch {
		case err == nil && !refusedSince.IsZero():
			longest = max(longest, now.Sub(refusedSince))
			refusedSince = time.Time{}
		case err != nil && refusedSince.IsZero():
			refusedSince = now
		}
		// sleep-lint:allow pace of a probing loop that runs until the stop channel closes
		time.Sleep(5 * time.Millisecond)
	}
}

// capturedLog is the process log of a test, readable while nodes still write to it.
type capturedLog struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (l *capturedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

// handoverLines are the lines a stop wrote about a handover: the WARN of one that failed and
// the INFO of one that named a successor. A stop that tried none writes neither.
func (l *capturedLog) handoverLines() (failed, handed []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range strings.Lines(l.text.String()) {
		switch {
		case strings.Contains(line, "could not hand leadership over"):
			failed = append(failed, strings.TrimSpace(line))
		case strings.Contains(line, "handed leadership to"):
			handed = append(handed, strings.TrimSpace(line))
		}
	}
	return failed, handed
}

// captureLog sends the process log to a buffer until the test ends.
func captureLog(t *testing.T) *capturedLog {
	t.Helper()
	captured := &capturedLog{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(captured, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return captured
}

// stopBound is the bound on what a handover may add to a stop, six election timeouts, at the
// Raft timeout the tests below run with.
const (
	stopRaftTimeout = 500 * time.Millisecond
	stopBound       = 6 * stopRaftTimeout
)

// handoverTimings is a profile whose leases outlive a successor's election: step_down_ms 600
// against the tens to hundreds of milliseconds two durable votes cost.
var handoverTimings = harness.Profile{
	"heartbeat_ms":      50,
	"step_down_ms":      600,
	"failover_ms":       1500,
	"dead_ms":           600000,
	"probe_interval_ms": 300,
	"probe_timeout_ms":  150,
	"probe_failures":    3,
}

// TestACleanStopOfTheLeaderLeavesNoElectionGap: a leader that is stopped cleanly hands leadership
// to another voter first, so the nodes that stay never wait out a heartbeat timeout and an
// election with no lease (BUG-0998). The cluster runs a Raft timeout of two seconds, so without a
// handover a follower may not even start an election for two seconds after the leader's last
// heartbeat, while its lease lapses after 600 ms; with one, the gap is what the successor's own
// election takes beyond the lease. The bound is half the Raft timeout: no election by timeout can
// end inside it.
func TestACleanStopOfTheLeaderLeavesNoElectionGap(t *testing.T) {
	const raftTimeout = 2 * time.Second
	const bound = raftTimeout / 2
	c := proofSetup(t, harness.Options{Timings: handoverTimings, RaftTimeout: raftTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leader {
			followers = append(followers, id)
		}
	}
	// Each follower reads an id it owns with its copy on the other follower, so a read needs
	// the follower's own lease and nothing from the node that stops.
	ids := map[string]string{
		followers[0]: proofIDsOwnedBy(t, c, followers[0], followers[1], "handover-a", 1)[0],
		followers[1]: proofIDsOwnedBy(t, c, followers[1], followers[0], "handover-b", 1)[0],
	}
	for via, id := range ids {
		if _, ok := proofInsertRetrying(t, c, via, id); !ok {
			t.Fatalf("writing %s through %s before the stop was never acknowledged", id, via)
		}
	}
	c.AwaitLeases(30 * time.Second)

	stop := make(chan struct{})
	stretches := make(map[string]time.Duration, len(followers))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for via, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stretch := unservedStretch(c, via, id, stop)
			mu.Lock()
			stretches[via] = stretch
			mu.Unlock()
		}()
	}
	// sleep-lint:allow lead-in so the probing readers are running before the leader is stopped; the gap is the test's setup of the measurement
	time.Sleep(200 * time.Millisecond)
	c.Stop(leader)
	stopped := time.Now()
	successor := ""
	for successor == "" && time.Since(stopped) < bound {
		for _, id := range followers {
			if c.Node(id).IsLeader() {
				successor = id
			}
		}
		// sleep-lint:allow polling interval inside a loop bounded by the election bound
		time.Sleep(5 * time.Millisecond)
	}
	// Longer than the Raft timeout plus an election, so a gap that an election by timeout
	// leaves is seen whole.
	// sleep-lint:allow deliberate window longer than the Raft timeout plus an election, so a gap left by an election by timeout is seen whole
	time.Sleep(2 * raftTimeout)
	close(stop)
	wg.Wait()

	if successor == "" {
		t.Errorf("%s after the leader %s was stopped cleanly neither %v leads: the stop left the others to elect by timeout", bound, leader, followers)
	}
	for _, via := range followers {
		if stretches[via] >= bound {
			t.Errorf("%s served no read for %s after the leader %s was stopped cleanly, want under %s (half the Raft timeout of %s)",
				via, stretches[via].Round(time.Millisecond), leader, bound, raftTimeout)
		}
	}
	// The cluster still works: a write through the successor is ordered and replicated.
	after := proofIDsOwnedBy(t, c, followers[0], followers[1], "handover-after", 1)[0]
	if _, err := c.Node(followers[1]).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: after}, {Key: "name", Value: "after"}}); err != nil {
		t.Errorf("a write after the handover was refused: %v", err)
	}
}

// TestAHandoverPassesOverAVoterThatIsGone: with one follower stopped, the leader's clean stop
// still hands leadership to the follower that is left, and does not spend its bound on the one
// that cannot answer. The successor is elected with the stopping leader's vote, which is why
// the leader waits to know it before it shuts its own Raft down.
func TestAHandoverPassesOverAVoterThatIsGone(t *testing.T) {
	logged := captureLog(t)
	c := proofSetup(t, harness.Options{RaftTimeout: stopRaftTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leader {
			followers = append(followers, id)
		}
	}
	gone, left := followers[0], followers[1]
	c.Kill(gone)
	var led atomic.Bool
	watched := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if c.Node(left).IsLeader() {
				led.Store(true)
			}
			// sleep-lint:allow pace of a leadership-watch loop that runs until the stop channel closes
			time.Sleep(time.Millisecond)
		}
	}()
	began := time.Now()
	c.Stop(leader)
	took := time.Since(began)
	close(stop)
	<-watched
	if took > stopBound {
		t.Errorf("stopping the leader %s with %s gone took %s, want under %s: the handover must not hold a stop", leader, gone, took.Round(time.Millisecond), stopBound)
	}
	failed, handed := logged.handoverLines()
	if len(failed) != 0 {
		t.Errorf("the stop of the leader %s logged a failed handover with %s gone and %s running: %v", leader, gone, left, failed)
	}
	if len(handed) != 1 || !strings.Contains(handed[0], "handed leadership to "+left+" ") {
		t.Errorf("the stop of the leader %s logged %v, want one line that it handed leadership to %s", leader, handed, left)
	}
	if !led.Load() {
		t.Errorf("%s never led while the leader %s stopped with %s gone: leadership was not handed to the voter that was left", left, leader, gone)
	}
}

// TestALeaderThatCannotReachAMajorityStopsWithoutAHandover: a leader cut off from every other
// voter has nobody to hand to, because nobody could be elected, and its stop does not wait for one.
func TestALeaderThatCannotReachAMajorityStopsWithoutAHandover(t *testing.T) {
	logged := captureLog(t)
	c := proofSetup(t, harness.Options{RaftTimeout: stopRaftTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	var rest []string
	for _, id := range c.IDs() {
		if id != leader {
			rest = append(rest, id)
		}
	}
	c.Partition([]string{leader}, rest)
	began := time.Now()
	c.Stop(leader)
	// One election timeout: a handover that was tried takes at least that long to give up on
	// two voters it cannot reach, and the check that there is a majority takes a leader lease,
	// half of it.
	if took := time.Since(began); took > stopBound/3 {
		t.Errorf("stopping the cut-off leader %s took %s, want under %s: with no majority in reach there is no handover to wait for", leader, took.Round(time.Millisecond), stopBound/3)
	}
	if failed, handed := logged.handoverLines(); len(failed)+len(handed) != 0 {
		t.Errorf("the cut-off leader %s tried a handover while it stopped, want none tried: %v %v", leader, failed, handed)
	}
	c.Heal()
	if successor := c.AwaitLeader(30 * time.Second); successor == leader {
		t.Errorf("the stopped node %s is reported as leader", leader)
	}
}

// TestAKilledLeaderHandsNothingOver: the harness's Kill is a leader lost without notice, so the
// failure tests keep meeting an election by timeout; only Stop, the stop a server makes on
// SIGTERM, hands over. With a Raft timeout of two seconds no follower can lead inside the first
// second after a kill.
func TestAKilledLeaderHandsNothingOver(t *testing.T) {
	const raftTimeout = 2 * time.Second
	c := proofSetup(t, harness.Options{Timings: handoverTimings, RaftTimeout: raftTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	c.Kill(leader)
	killed := time.Now()
	for time.Since(killed) < raftTimeout/2 {
		for _, id := range c.Running() {
			if c.Node(id).IsLeader() {
				t.Fatalf("%s leads %s after the leader %s was killed: a kill must not hand leadership over", id, time.Since(killed).Round(time.Millisecond), leader)
			}
		}
		// sleep-lint:allow polling interval inside a loop bounded by raftTimeout/2; the loop is the assertion window
		time.Sleep(5 * time.Millisecond)
	}
	if successor := c.AwaitLeader(30 * time.Second); successor == leader {
		t.Fatalf("the killed node %s is reported as leader", leader)
	}
}

// TestACleanStopWithAStalledVoterStaysInsideItsBound: a follower that has stopped answering
// without closing anything, and that the committed state does not hold down yet, must not hold
// the leader's clean stop past its bound or keep leadership from the voter that does answer
// (BUG-0998). A transfer to the frozen voter left the library waiting on a call nothing could
// abort: the healthy voter was refused "transfer in progress", and the library's shutdown waited
// out the transport's timeout, twenty seconds in all. Either follower may be the first target, so
// each is stalled in turn.
func TestACleanStopWithAStalledVoterStaysInsideItsBound(t *testing.T) {
	const raftTimeout, bound = stopRaftTimeout, stopBound
	for stalledIndex := range 2 {
		t.Run([]string{"first follower stalled", "second follower stalled"}[stalledIndex], func(t *testing.T) {
			c := proofSetup(t, harness.Options{Timings: handoverTimings, RaftTimeout: raftTimeout})
			leader := c.AwaitLeader(10 * time.Second)
			var followers []string
			for _, id := range c.IDs() {
				if id != leader {
					followers = append(followers, id)
				}
			}
			stalled, healthy := followers[stalledIndex], followers[1-stalledIndex]
			c.AwaitLeases(30 * time.Second)
			c.Stall(stalled, true)
			t.Cleanup(func() { c.Stall(stalled, false) })

			var led atomic.Bool
			watched := make(chan struct{})
			stop := make(chan struct{})
			go func() {
				defer close(watched)
				for {
					select {
					case <-stop:
						return
					default:
					}
					if c.Node(healthy).IsLeader() {
						led.Store(true)
					}
					// sleep-lint:allow pace of a leadership-watch loop that runs until the stop channel closes
					time.Sleep(time.Millisecond)
				}
			}()
			began := time.Now()
			c.Stop(leader)
			took := time.Since(began)
			close(stop)
			<-watched
			t.Logf("stopping the leader %s with %s stalled took %s", leader, stalled, took.Round(time.Millisecond))
			if took > bound {
				t.Errorf("stopping the leader %s with %s stalled took %s, want under %s (six election timeouts of %s)",
					leader, stalled, took.Round(time.Millisecond), bound, raftTimeout)
			}
			if !led.Load() {
				t.Errorf("%s never led while the leader %s stopped with %s stalled: leadership was not handed to the voter that answers", healthy, leader, stalled)
			}
		})
	}
}
