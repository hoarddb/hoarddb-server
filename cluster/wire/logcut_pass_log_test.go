package wire

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// passLog captures what the node logs through slog while a test runs, one line per record with its level.
type passLog struct {
	mu    sync.Mutex
	lines []string
}

type passHandler struct{ log *passLog }

func (h passHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (h passHandler) Handle(_ context.Context, record slog.Record) error {
	h.log.mu.Lock()
	defer h.log.mu.Unlock()
	h.log.lines = append(h.log.lines, record.Level.String()+" "+record.Message)
	return nil
}
func (h passHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h passHandler) WithGroup(string) slog.Handler      { return h }

// passCapture routes slog to a passLog until the test ends.
func passCapture(t *testing.T) *passLog {
	t.Helper()
	captured := &passLog{}
	previous := slog.Default()
	slog.SetDefault(slog.New(passHandler{captured}))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return captured
}

// with returns the captured lines that start with level and contain every fragment.
func (l *passLog) with(level string, fragments ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []string
	for _, line := range l.lines {
		if !strings.HasPrefix(line, level+" ") {
			continue
		}
		match := true
		for _, fragment := range fragments {
			match = match && strings.Contains(line, fragment)
		}
		if match {
			found = append(found, line)
		}
	}
	return found
}

// passOverCap is a policy that wants everything K allows and has a cap the test log is over.
func passOverCap() *LogPolicy { return &LogPolicy{Window: 0, MaxBytes: 1} }

// TestTheCapNeverOverridesARefusalAndWarnsOnce: a pass that a refusal stops logs each class of refusal once per
// episode, at WARN while the log is over its cap, and removes nothing. [BREAK: key on the sentence; remember
// only the last key; no RemovalFailed check; stuck returns before the pass]
func TestTheCapNeverOverridesARefusalAndWarnsOnce(t *testing.T) {
	const capSentence = "over replication.log_max_bytes"

	t.Run("a: an open seed warns once and a changed count does not warn again", func(t *testing.T) {
		captured := passCapture(t)
		node, dir, _ := cutClusterNode(t)
		node.cfg.LogPolicy = passOverCap()
		before := cutLogFiles(t, dir)
		cutOpenSeed(t, node)
		for range 5 {
			passTick(t, node)
		}
		second := &seedPin{id: [16]byte{0xC3}, snapshot: node.kv.NewSnapshot(), touched: time.Now()}
		node.cl.seed.mu.Lock()
		node.cl.seed.pins[second.id] = second
		node.cl.seed.mu.Unlock()
		t.Cleanup(func() { second.snapshot.Discard() })
		for range 5 {
			passTick(t, node)
		}
		if got := captured.with("WARN", "sending", capSentence); len(got) != 1 {
			t.Errorf("ten ticks under an open seed logged %d WARN lines, want 1: %q", len(got), got)
		}
		if after := cutLogFiles(t, dir); len(after) < len(before) {
			t.Errorf("a pass removed log files while a seed was open: %v then %v", before, after)
		}
	})

	t.Run("c: two reasons alternating log two WARN lines in all", func(t *testing.T) {
		captured := passCapture(t)
		node, _, db := cutClusterNode(t)
		node.cfg.LogPolicy = passOverCap()
		slots := cutHeldWithCursor(node, db)
		cutSetRecordState(t, node, slots[0], db, machine.SeedSeeding)
		for i := range 8 {
			closeSeed := func() {}
			if i%2 == 0 {
				closeSeed = cutOpenSeed(t, node)
			}
			passTick(t, node)
			closeSeed()
		}
		if got := captured.with("WARN", capSentence); len(got) != 2 {
			t.Errorf("alternating A, B, A, B logged %d WARN lines, want 2: %q", len(got), got)
		}
	})

	t.Run("d: a failed removal logs one ERROR and later ticks do no sample, walk or sync", func(t *testing.T) {
		captured := passCapture(t)
		var failing sync.Once
		var armed bool
		restore := storage.WrapWALRemovalForTest(func(op, _ string, call func() error) error {
			if op == "remove" && armed {
				var err error
				failing.Do(func() { err = errors.New("injected unlink failure") })
				if err != nil {
					return err
				}
			}
			return call()
		})
		node, _, _ := cutNode(t)
		restore()
		armed = true
		node.cfg.LogPolicy = passOverCap()
		syncs := 0
		realSync := node.cut.sync
		node.cut.sync = func() error { syncs++; return realSync() }
		checks := 0
		cutOnStage(t, func(_ *Node, stage cutStage) {
			if stage == cutChecked {
				checks++
			}
		})
		for range 10 {
			passTick(t, node)
		}
		if got := captured.with("ERROR", "Removing the oldest log segment failed"); len(got) != 1 {
			t.Errorf("a failed removal logged %d ERROR lines, want 1: %q", len(got), got)
		}
		if syncs != 1 || checks != 1 {
			t.Errorf("ten ticks made %d store syncs and reached the checked stage %d times, want one each (the failing attempt) and none after", syncs, checks)
		}
	})

	t.Run("e: a sentinel the node could not remove does not stop the pass", func(t *testing.T) {
		node, dir, _ := cutNode(t)
		node.cfg.LogPolicy = passOverCap()
		node.cut.mu.Lock()
		node.cut.stuck = true
		node.cut.mu.Unlock()
		before := len(cutLogFiles(t, dir))
		passTick(t, node)
		if after := len(cutLogFiles(t, dir)); after >= before {
			t.Errorf("a stuck cutter left the log at %d files (was %d): the pass did not run", after, before)
		}
	})

	t.Run("the log back under the cap logs one INFO", func(t *testing.T) {
		captured := passCapture(t)
		node, _, _ := cutNode(t)
		node.cfg.LogPolicy = passOverCap()
		passTick(t, node)
		node.cfg.LogPolicy = &LogPolicy{Window: 0, MaxBytes: 1 << 40}
		passTick(t, node)
		if got := captured.with("INFO", "back under replication.log_max_bytes"); len(got) != 1 {
			t.Errorf("crossing back under the cap logged %d INFO lines, want 1: %q", len(got), got)
		}
	})
}

// TestAFailedSecondRemovalIsLoggedOnce: a pass that removed a segment and then failed on the next one still logs
// the ERROR once, and later ticks stay quiet. The line used to need Removed == 0, so a failure after a partial
// removal was never logged and the log grew to the disk with only the gauge to show it. [BREAK: require Removed
// == 0 for the removal-failure line]
func TestAFailedSecondRemovalIsLoggedOnce(t *testing.T) {
	captured := passCapture(t)
	var removals int
	var armed bool
	restore := storage.WrapWALRemovalForTest(func(op, _ string, call func() error) error {
		if op == "remove" && armed {
			removals++
			if removals == 2 {
				return errors.New("injected unlink failure")
			}
		}
		return call()
	})
	node, dir, _ := cutNode(t)
	restore()
	armed = true
	node.cfg.LogPolicy = passOverCap()
	before := len(cutLogFiles(t, dir))
	for range 6 {
		passTick(t, node)
	}
	if removals < 2 {
		t.Fatalf("only %d removal(s) were tried, so the test never reached a failing second one (the log held %d files)", removals, before)
	}
	if got := captured.with("ERROR", "Removing the oldest log segment failed"); len(got) != 1 {
		t.Errorf("a failed second removal logged %d ERROR lines, want 1: %q", len(got), got)
	}
}
