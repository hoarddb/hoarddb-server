package harness_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// turnLink answers every walk question about the member named in *only as a copy that is replaying its log, and
// every other one as the member does: two copies behind in turn, from one node's point of view.
type turnLink struct {
	wire.CutWalkLink
	only *atomic.Value // string, "" for no member
}

func (l turnLink) QueryPositionsOn(ctx context.Context, target string, lane peer.Lane, db uint64, slots []uint16) ([]wire.PositionBatchEntry, error) {
	entries, err := l.CutWalkLink.QueryPositionsOn(ctx, target, lane, db, slots)
	if only, _ := l.only.Load().(string); err == nil && only == target {
		for i := range entries {
			entries[i].State = wire.PositionBatchReplaying
		}
	}
	return entries, err
}

// warnCounter is a slog handler that keeps the WARN records whose message holds a word.
type warnCounter struct {
	mu    *sync.Mutex
	word  string
	lines *[]string
}

func (w warnCounter) Enabled(context.Context, slog.Level) bool { return true }
func (w warnCounter) Handle(_ context.Context, record slog.Record) error {
	if record.Level == slog.LevelWarn && strings.Contains(record.Message, w.word) {
		w.mu.Lock()
		*w.lines = append(*w.lines, record.Message)
		w.mu.Unlock()
	}
	return nil
}
func (w warnCounter) WithAttrs([]slog.Attr) slog.Handler { return w }
func (w warnCounter) WithGroup(string) slog.Handler      { return w }

// TestTwoCopiesBehindInTurnGiveOneOverCapWarning (BUG-0829): the log over the cap, a walk whose first refusal
// names copy A on one tick and copy B on the next, ten or more ticks: one WARN, because the stop key is the
// class ("walk-not-ready") and not the member the sentence names. While the walk refuses. A toggle between two
// ticks can let one walk through, which removes and ends the episode, so the run counts only the WARN lines.
// [BREAK: a stop key that names the node]
func TestTwoCopiesBehindInTurnGiveOneOverCapWarning(t *testing.T) {
	const database = "turn"
	var only atomic.Value
	only.Store("")
	var probed string
	var mu sync.Mutex
	var lines []string
	previous := slog.Default()
	slog.SetDefault(slog.New(warnCounter{mu: &mu, word: "replication.log_max_bytes", lines: &lines}))
	defer slog.SetDefault(previous)

	c := harness.NewCluster(t, 3, harness.Options{
		WCTimeout: 5 * time.Second, RetentionCheck: 200 * time.Millisecond, LogSegmentBytes: 4096,
		LogPolicy: &wire.LogPolicy{Window: 0, MaxBytes: 8192},
		CutWalk: func(id string, link wire.CutWalkLink) wire.CutWalkLink {
			if probed == "" {
				probed = id // the first node opened is the one whose walk is rewritten
			}
			if id != probed {
				return link
			}
			return turnLink{CutWalkLink: link, only: &only}
		},
	})
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
	node := probed
	var partners []string
	for _, id := range c.IDs() {
		if id != node {
			partners = append(partners, id)
		}
	}
	// Both partners answer behind from the first write on, so the walk refuses before it can remove anything.
	only.Store(partners[0])
	replaceSeed(t, c, database, 2, 10)
	for i := range 120 {
		replaceInsert(t, c, database, fmt.Sprintf("fill-%d", i))
	}
	if before := walBytes(t, c, node); before <= 8192 {
		t.Fatalf("SCENARIO NOT REACHED: the log of %s holds %d bytes, not over the cap of 8192", node, before)
	}
	for tick := range 14 {
		only.Store(partners[tick%2])
		time.Sleep(200 * time.Millisecond) // sleep-lint:allow spaces the alternation ticks; the 14-tick count decides
	}
	only.Store("")
	mu.Lock()
	got := copyLines(lines)
	mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("fourteen ticks with the refusal alternating between %v gave %d over-cap WARN lines in the whole run, want 1: %q", partners, len(got), got)
	}
}

// copyLines copies lines so the caller reads them outside the lock.
func copyLines(lines []string) []string { return append([]string(nil), lines...) }
