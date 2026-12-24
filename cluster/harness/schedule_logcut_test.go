package harness_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestRandomScheduleWithLogCuts (BUG-0829) is the wide seeded schedule with the automatic log retention pass
// on every node, small segments, a window and a cap small enough that the pass removes segments during the
// run, the armed cut started on random nodes by a rand.Rand of its own (so the existing seeds keep their
// schedules), and kills that leave each store as a kill -9 does. Besides the ledger's verdicts, every node
// must open and every acknowledged write must read back. A real loss prints a line that begins
// LOG-CUT-LOSS:, which is never a known failure. Replay a seed with HOARDDB_HARNESS_SEED=<n>, as
// TestRandomSchedule.
func TestRandomScheduleWithLogCuts(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_FAULT") != "1" {
		t.Skip("set HOARDDB_HARNESS_FAULT=1 to run the seeded fault schedules")
	}
	seeds := seedsToRun(t)
	steps := scheduleStepsToRun(t)
	t.Logf("seeds %v, %d steps each", seeds, steps)
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runLogCutSchedule(t, harness.NewWideSchedule(seed, 2, steps, harness.P1))
		})
	}
}

// TestALogCutScheduleThatRestartsAtEveryStepCutsItsLog is BUG-1259 on a fixed seed. Seed 80308847 draws one
// member and restarts it at every step, so between two steps the member is up for less time than the
// retention pass needs, and the run ended with no segment removed. It runs in every test pass, with no
// HOARDDB_HARNESS_FAULT gate, as TestAShortScheduleOfFixedSeedsLeavesTheLedgerClean does.
func TestALogCutScheduleThatRestartsAtEveryStepCutsItsLog(t *testing.T) {
	schedule := harness.NewWideSchedule(80308847, 2, 8, harness.P1)
	restarts := 0
	for _, step := range schedule.Steps {
		if step.Kind == harness.StepRestartAll {
			restarts++
		}
	}
	if schedule.N != 1 || restarts != len(schedule.Steps) {
		t.Fatalf("SCENARIO NOT REACHED: the seed draws %d members and %d restarts in %d steps, want one member restarted at every step", schedule.N, restarts, len(schedule.Steps))
	}
	runLogCutSchedule(t, schedule)
}

// TestEachNodeHasTheWholeBoundToCutItsLog: on a loaded host one node's turn took 45 s of the minute, and
// the last node was failed after 6 s with a message that said it had a minute (BUG-1259, seed 464087710).
// The clock is synctest's, so the test takes no real time.
func TestEachNodeHasTheWholeBoundToCutItsLog(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	const bound = time.Minute
	// run gives each node a log that is cut after the node's own share of writes, and returns how long each
	// node was written to.
	run := func(cutAfter map[string]time.Duration) (map[string]time.Duration, error) {
		written := map[string]time.Duration{}
		err := writeUntilCut(ids, bound, func(id string) bool { return written[id] >= cutAfter[id] }, func(id string) error {
			time.Sleep(time.Second) // sleep-lint:allow a write's duration on the fake clock
			written[id] += time.Second
			return nil
		})
		return written, err
	}
	synctest.Test(t, func(t *testing.T) {
		if written, err := run(map[string]time.Duration{"n1": 45 * time.Second, "n2": 45 * time.Second, "n3": 45 * time.Second}); err != nil {
			t.Errorf("every node cuts its log after 45s of its own writes, inside the bound of %s, but the turns ended after %v: %v", bound, written, err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		written, err := run(map[string]time.Duration{"n1": 45 * time.Second, "n2": time.Hour})
		if err == nil || !strings.Contains(err.Error(), "n2 removed no segment within 1m0s") {
			t.Errorf("n2 never cuts its log: got %v, want an error that names n2 and the bound", err)
		}
		if written["n2"] < bound-time.Second || written["n2"] > bound+time.Second {
			t.Errorf("n2 was failed after %s of its own writes, want the bound of %s", written["n2"], bound)
		}
	})
}

// logCutLoss prints the marker line and fails the test.
func logCutLoss(t *testing.T, seed int64, format string, args ...any) {
	t.Helper()
	t.Errorf("seed %d: LOG-CUT-LOSS: %s\nreplay: HOARDDB_HARNESS_FAULT=1 HOARDDB_HARNESS_SEED=%d go test ./cluster/harness -race -count=1 -p 1 -run TestRandomScheduleWithLogCuts", seed, fmt.Sprintf(format, args...), seed)
}

// cutEveryLog writes acknowledged documents on every node until each has removed a segment of its log, so
// every fault of the schedule meets a node whose log was cut, whatever the seed draws. The schedule cannot
// promise that by itself (BUG-1259): its clients insert twelve ids and every later insert of one is refused,
// and a seed that restarts a member at every step leaves it no time for a retention pass. The writes go
// through the ledger, so its verdicts cover the records that only the store still holds after the cut.
func cutEveryLog(t *testing.T, c *harness.Cluster, l *harness.Ledger, cut func(id string) bool) {
	t.Helper()
	documents := map[string]string{}
	for _, id := range c.IDs() {
		documents[id] = ledgerIDOwnedBy(t, c, id, "cut-"+id)
	}
	if err := writeUntilCut(c.IDs(), time.Minute, cut, func(id string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := l.Upsert(ctx, c, id, "cut-"+id, documents[id])
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// writeUntilCut gives each node a turn of writes that ends when cut reports the node, and returns an error
// that names the first node whose turn reached bound. Each turn has the whole bound: under host load one
// turn can take most of a minute.
func writeUntilCut(ids []string, bound time.Duration, cut func(id string) bool, write func(id string) error) error {
	for _, id := range ids {
		deadline := time.Now().Add(bound)
		var last error
		for !cut(id) {
			if time.Now().After(deadline) {
				return fmt.Errorf("SCENARIO NOT REACHED: %s removed no segment within %s of writes to a healthy cluster, before the first step (last write: %v)", id, bound, last)
			}
			last = write(id)
			// sleep-lint:allow paces the writes: the pass removes by age, so writing faster only makes a longer log
			time.Sleep(5 * time.Millisecond)
		}
	}
	return nil
}

func runLogCutSchedule(t *testing.T, schedule harness.Schedule) {
	began := time.Now()
	seed := schedule.Seed
	options := scheduleClusterOptions()
	options.OnOpenRefused = func(id string, err error) {
		logCutLoss(t, schedule.Seed, "%s refused to open on the log and store a cut left: %v", id, err)
	}
	if schedule.Stops {
		options.StopDrain = 8 * time.Second
	}
	var removed atomic.Int32
	var cut sync.Map // the ids of the nodes that have removed a segment
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if stage == "removed" {
			removed.Add(1)
			cut.Store(id, true)
		}
	})
	defer restore()
	schedule.LiveStoreKills = true
	schedule.Kills = &harness.KillCounts{}

	c := ledgerSetupN(t, schedule.N, schedule.ReplicationFactor(), options)
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: "c1-0"})

	// The sentinel is armed on a random running node every few hundred milliseconds by a source of its own.
	armer := rand.New(rand.NewSource(seed ^ 0x6c6f67637574))
	stop, armed := make(chan struct{}), sync.WaitGroup{}
	var stopOnce sync.Once
	endArming := func() { stopOnce.Do(func() { close(stop); armed.Wait() }) }
	defer endArming()
	armed.Add(1)
	go func() {
		defer armed.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(300+armer.Intn(700)) * time.Millisecond):
			}
			running := c.Running()
			if len(running) == 0 {
				continue
			}
			sentinel := filepath.Join(c.DataDir(running[armer.Intn(len(running))]), "CUT_LOG_ONCE")
			// A node killed between the listing and the write has no directory to arm: nothing to record.
			if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
				t.Logf("arming %s: %v", sentinel, err)
			}
		}
	}()

	cutEveryLog(t, c, l, func(id string) bool { _, done := cut.Load(id); return done })
	before := removed.Load()
	verdicts := schedule.Run(t, c, l)
	endArming()

	if running := c.Running(); len(running) != schedule.N {
		logCutLoss(t, seed, "after settling, only %v are running: a node did not open on the log a cut left", running)
	}
	wantVerdicts := 8
	if len(verdicts) != wantVerdicts {
		t.Fatalf("seed %d: the ledger and the audit returned %d verdicts, want %d", seed, len(verdicts), wantVerdicts)
	}
	for _, v := range verdicts {
		if v.OK {
			continue
		}
		if v.Name == harness.InvNoAckedWriteLost && len(v.Lost) > 0 {
			logCutLoss(t, seed, "%d acknowledged write(s) %v are absent or older on a node: %s", len(v.Lost), v.Lost, v.Detail)
			continue
		}
		t.Errorf("seed %d: %s was violated: %s (after %+v)\nreplay: HOARDDB_HARNESS_FAULT=1 HOARDDB_HARNESS_SEED=%d go test ./cluster/harness -race -count=1 -p 1 -run TestRandomScheduleWithLogCuts", seed, v.Name, v.Detail, v.After, seed)
	}
	t.Logf("seed %d: %d segments removed, %d of them before the first step, %d kills left the live store, %d closed cleanly, took %s", seed, removed.Load(), before, schedule.Kills.LiveStore.Load(), schedule.Kills.Clean.Load(), time.Since(began).Round(time.Second))
	// cutEveryLog already fails a run whose nodes cut nothing. This is what fails the fixed-seed test of
	// BUG-1259 if the schedule ever starts without it.
	if removed.Load() == 0 {
		t.Errorf("SCENARIO NOT REACHED: seed %d: no segment was removed during the run (window %s, cap %d bytes)", seed, options.LogPolicy.Window, options.LogPolicy.MaxBytes)
	}
}
