package harness_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The checks before the first removal (BUG-0829). An attempt passes its cheap refusals, then samples,
// walks, syncs the store and removes. Anything that starts after the sample needs nothing below the cut
// point; a move that starts between the cheap refusals and the sample is seen only by the checks before
// the first removal, so those are the cheap refusals as a whole.

// cutLogSegmentBytes is the size at which a node's log rotates outside a test's small-segment writes.
const cutLogSegmentBytes = 64 << 20

// cutParking parks the attempts of one node at named stages until the test releases them.
type cutParking struct {
	node    string
	reached map[string]chan struct{}
	release map[string]chan struct{}
	once    map[string]*sync.Once
	freed   map[string]*sync.Once
}

// cutParkAt installs the log cut hook for this process: node's attempt parks at each of stages once.
// Every stage is released when the test ends, so a failing test never leaves an attempt parked.
func cutParkAt(t *testing.T, node string, stages ...string) *cutParking {
	t.Helper()
	p := &cutParking{node: node, reached: map[string]chan struct{}{}, release: map[string]chan struct{}{},
		once: map[string]*sync.Once{}, freed: map[string]*sync.Once{}}
	for _, stage := range stages {
		p.reached[stage], p.release[stage] = make(chan struct{}), make(chan struct{})
		p.once[stage], p.freed[stage] = &sync.Once{}, &sync.Once{}
	}
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if id != p.node {
			return
		}
		once, ok := p.once[stage]
		if !ok {
			return
		}
		parked := false
		once.Do(func() { parked = true; close(p.reached[stage]) })
		if parked {
			<-p.release[stage]
		}
	})
	t.Cleanup(func() {
		for _, stage := range stages {
			p.free(stage)
		}
		restore()
	})
	return p
}

// free lets an attempt parked at stage go on.
func (p *cutParking) free(stage string) {
	p.freed[stage].Do(func() { close(p.release[stage]) })
}

// cutRunning is one attempt running on its own goroutine.
type cutRunning struct {
	done    chan struct{}
	outcome wire.LogCutOutcome
}

func cutStart(c *harness.Cluster, node string) *cutRunning {
	running := &cutRunning{done: make(chan struct{})}
	go func() {
		defer close(running.done)
		running.outcome = c.AttemptLogCut(node)
	}()
	return running
}

// await waits until the attempt is parked at stage; an attempt that returned first did not reach it.
func (p *cutParking) await(t *testing.T, running *cutRunning, stage string) {
	t.Helper()
	select {
	case <-p.reached[stage]:
	case <-running.done:
		t.Fatalf("SCENARIO NOT REACHED: the attempt on %s returned before stage %s: %+v", p.node, stage, running.outcome)
	case <-time.After(2 * time.Minute):
		t.Fatalf("SCENARIO NOT REACHED: the attempt on %s did not reach stage %s within 2 minutes", p.node, stage)
	}
}

// result waits for the attempt to return.
func (r *cutRunning) result(t *testing.T) wire.LogCutOutcome {
	t.Helper()
	select {
	case <-r.done:
		return r.outcome
	case <-time.After(2 * time.Minute):
		t.Fatal("the released attempt did not return within 2 minutes")
		return wire.LogCutOutcome{}
	}
}

// startParked starts an attempt on the parked node and waits until it is parked at stage. An attempt
// refused before it, by a running member the fast failure detector committed down on a loaded host (the
// harness does not ask for its activation by itself), is started again for up to a minute, with that
// member activated through the leader; keepDown is a member the test took down on purpose.
func (p *cutParking) startParked(t *testing.T, c *harness.Cluster, stage, keepDown string) *cutRunning {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		running := cutStart(c, p.node)
		select {
		case <-p.reached[stage]:
			return running
		case <-running.done:
			if time.Now().After(deadline) {
				t.Fatalf("SCENARIO NOT REACHED: the attempts on %s return before stage %s: %+v", p.node, stage, running.outcome)
			}
			t.Logf("not yet: the attempt on %s returned before stage %s: %s", p.node, stage, running.outcome.Refusal)
			for _, id := range c.Running() {
				if id != keepDown {
					activateIfDown(t, c, id)
				}
			}
			c.AwaitLeases(30 * time.Second)
		case <-time.After(2 * time.Minute):
			t.Fatalf("SCENARIO NOT REACHED: the attempt on %s did not reach stage %s within 2 minutes", p.node, stage)
		}
	}
}

// cutWriteOwned writes count documents of cutJoinDatabase that node owns now, through node.
func cutWriteOwned(t *testing.T, c *harness.Cluster, node, prefix string, count int) {
	t.Helper()
	written := 0
	for i := 0; written < count && i < 20_000; i++ {
		id := fmt.Sprintf("%s-%d", prefix, i)
		var owner string
		bug0834Retry(t, "placing "+id, func(ctx context.Context) error {
			var err error
			owner, _, err = c.Node(node).Owner(ctx, cutJoinDatabase, replaceBucket, id)
			return err
		})
		if owner != node {
			continue
		}
		bug0834Retry(t, "writing "+id, func(ctx context.Context) error {
			_, err := c.Node(node).Upsert(ctx, cutJoinDatabase, replaceBucket, docOf(id, "Ada"))
			return err
		})
		written++
	}
	if written < count {
		t.Fatalf("SCENARIO NOT REACHED: %s owns %d of the ids tried, want %d", node, written, count)
	}
}

// cutReplace commits the replacement of victim on its own address, asking the leader of the moment again
// while the answer says to retry: a leader election under load is not what the tests here are about.
func cutReplace(t *testing.T, c *harness.Cluster, victim string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := c.Membership(c.AwaitLeader(time.Minute)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true)
		if err == nil {
			return
		}
		// A repeat finishes a replace whose commit landed and whose rest did not, and one that met the row
		// moving between its read and its commit reads it again.
		retry := strings.Contains(err.Error(), "retry in a moment") || strings.Contains(err.Error(), "run the change again")
		if !retry || time.Now().After(deadline) {
			t.Fatalf("replace-node %s --accept-loss: %v", victim, err)
		}
		time.Sleep(200 * time.Millisecond) // sleep-lint:allow retry of a refusal that says "retry in a moment"
	}
}

// cutSending is the number of slots of db that node is handing over and has not handed over yet.
func cutSending(c *harness.Cluster, node string, db uint64) int {
	counts := c.Node(node).HandoffHoldCounts(db)
	return counts.Held - counts.Awaiting
}

// TestAHandoverThatOpensAfterTheWalkStopsTheCut covers the check before the first removal, for a hold
// that opens after the walk. The attempt passes its cheap refusals with every member settled, a member
// starts joining, the attempt walks, and the member is activated and becomes the owner of slots this node
// held at two copies. The hold on those slots opens after the walk; the checks before the first removal
// see it. [BREAK: drop the handover rule from the cheap refusals]
func TestAHandoverThatOpensAfterTheWalkStopsTheCut(t *testing.T) {
	cutJoinLayout(t, 2, func(t *testing.T, c *harness.Cluster, victim string) {
		node := otherRunning(t, c, victim)
		db := uint64(c.Node(node).State().Databases[0].ID)
		c.SmallLogSegments(node, 1024)
		cutWriteOwned(t, c, node, "hand", 120)
		// Small segments for those writes only: a log that rotates every kilobyte while thousands of seed
		// bits are committed slows the seeding until the leader loses its lease.
		c.SmallLogSegments(node, cutLogSegmentBytes)
		before := cutLogFiles(t, c, node)

		park := cutParkAt(t, node, "checked", "walked")
		running := park.startParked(t, c, "checked", "")

		wipeAndAwaitDown(t, c, victim)
		cutReplace(t, c, victim)
		c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
			counts := c.Node(victim).SeedCounts()
			return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
		})
		// The walk asks the replaced member for its positions, and a pair it seeded is level only once it has
		// read this node's log, which its seed counts do not say. The attempt goes on when a walk of its own
		// would pass; a walk that refuses here would refuse the attempt before the stage the test is about.
		// The copies read the log slot by slot, so the walk's refusal names a later slot as they go: the wait
		// lasts while it moves, and stops when one refusal stands for the seeding's stall bound.
		last, moved := "", time.Now()
		c.Await("the copies of "+node+"'s pairs to answer its walk ready and level", replaceSeedCeiling, func() bool {
			refusal := c.Node(node).LogCutWalkForTest(context.Background())
			if refusal != last {
				last, moved = refusal, time.Now()
				t.Logf("not yet: %s", refusal)
			}
			if refusal != "" && time.Since(moved) > replaceSeedStall {
				t.Fatalf("SCENARIO NOT REACHED: the walk of %s refused the same way for %s: %s", node, replaceSeedStall, refusal)
			}
			return refusal == ""
		})
		park.free("checked")
		park.await(t, running, "walked")

		// The member must not read this node's log, or the hold ends when the slots are handed over.
		for _, other := range c.Running() {
			if other != victim {
				c.DropChannel(victim, other, transport.ChannelData, 1<<20)
			}
		}
		c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
		// Until the handoff has seen the activation's epoch the refusal is the epoch sentence.
		c.Await(node+" to hold the slots it hands over to "+victim, 30*time.Second, func() bool { return cutSending(c, node, db) > 0 })
		park.free("walked")
		outcome := running.result(t)
		if cutSending(c, node, db) == 0 {
			t.Fatalf("SCENARIO NOT REACHED: %s holds no slot it hands over after its attempt", node)
		}
		cutRequireRefused(t, c, node, before, outcome, "on "+node+" with a hold that opened after its walk",
			"log cut: not run. This node is handing ", "to node "+victim, "and a slot's new owner is brought level from this node's log", "'nodes'")
		for _, other := range c.Running() {
			if other != victim {
				c.DropChannel(victim, other, transport.ChannelData, 0)
			}
		}
	})
}
