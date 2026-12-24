package wire

import (
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The automatic retention pass (BUG-0829). On each retention tick with no armed sentinel, a node with a log
// policy asks whether the age window or the byte cap wants anything removed and, if so, runs the cut's own
// attempt with one more upper bound on what it removes. The policy is never safety: it enters the attempt only
// as min(K, Q), so a wrong clock or a stale view changes how much of what K allows is removed, never more than
// K.
//
// Cost: nothing per bucket. A tick the policy wants nothing from reads one retention view; one that proceeds is
// the armed attempt's cost.

// LogPolicy is replication.retained_log_seconds and replication.log_max_bytes as the node reads them. A nil
// policy on NodeConfig means no automatic pass; a zero Window inside a policy means no age window.
type LogPolicy struct {
	// Window is how long the node keeps log records that nothing else needs; 0 keeps only what is needed.
	Window time.Duration
	// MaxBytes is the log's target size, spare included.
	MaxBytes int64
}

// keepFrom is Q for a retention view read at now: the later of the age bound and the byte bound, unbounded when
// either bounds nothing (that one removes the most, and K decides). With no age window the cap cannot bind, as
// the age bound already removes everything K allows.
func (p LogPolicy) keepFrom(view storage.WALRetention, now time.Time) (keepFrom uint64, bounded bool) {
	if p.Window <= 0 {
		return 0, false
	}
	byAge, ageBounded := view.KeepFromAge(now.Add(-p.Window))
	byBytes, bytesBounded := view.KeepFromBytes(p.MaxBytes)
	if !ageBounded || !bytesBounded {
		return 0, false
	}
	return max(byAge, byBytes), true
}

// runPass is one pass started by the tick, on the cutter's goroutine, holding the cutter's claim.
func (c *logCutter) runPass() {
	n := c.node
	if n.wal.RemovalFailed() != nil {
		// RemoveOldestSynced refuses every later call until the node restarts, so a sample, a walk and a store
		// sync would all be for nothing.
		return
	}
	view, err := n.wal.RetentionView()
	if err != nil {
		slog.Warn(n.logUnreadable(err))
		return
	}
	policy, bounded := n.cfg.LogPolicy.keepFrom(view, c.clock.now())
	wanted := uint64(math.MaxUint64)
	if bounded {
		wanted = policy - 1
	}
	if segments, _ := view.RemovableThrough(wanted); segments == 0 {
		// Nothing to remove still moves the cap's episode: a log that fell back under the cap says so once.
		c.sayWhatHolds(LogCutOutcome{}, view)
		return
	}
	outcome, _ := n.attemptLogCut(n.stopCtx, cutRequest{pass: true, policy: policy, bounded: bounded})
	c.sayWhatHolds(outcome, view)
}

// overCap reports whether the log holds more than the policy's cap.
func (p *LogPolicy) overCap(view storage.WALRetention) bool {
	return p != nil && p.MaxBytes > 0 && view.Bytes > p.MaxBytes
}

// sayWhatHolds logs, once per stop key in the current episode, why a pass that wanted a removal made none, at
// WARN when the log is over its cap and INFO otherwise. The episode ends, and the set of keys is cleared,
// when a pass removes something and when the log crosses the cap in either direction, so the first reason
// after a crossing is logged at its new level. view is the log as the pass read it before it ran.
func (c *logCutter) sayWhatHolds(outcome LogCutOutcome, view storage.WALRetention) {
	policy := c.node.cfg.LogPolicy
	over := policy.overCap(view)
	c.mu.Lock()
	crossed := over != c.overCap
	backUnder := crossed && !over
	if crossed || outcome.Removed > 0 {
		c.logged = nil
	}
	c.overCap = over
	key := outcome.StopKey
	// A removal failure is logged whatever was removed before it: the pass stops on it for good, so this is the
	// only line the operator gets.
	fresh := key != "" && key != stopStopping && (outcome.Removed == 0 || key == stopRemovalFailed) && !c.logged[key]
	if fresh {
		if c.logged == nil {
			c.logged = map[string]bool{}
		}
		c.logged[key] = true
	}
	c.mu.Unlock()
	if backUnder {
		slog.Info(fmt.Sprintf("log retention: the log holds %s, back under replication.log_max_bytes (%s).", logBytes(view.Bytes), logBytes(policy.MaxBytes)))
	}
	if !fresh {
		return
	}
	text := outcome.Refusal
	if text == "" {
		text = fmt.Sprintf("log retention: nothing is removed yet: log sequence %d is the lowest the log still needs, held by %s.",
			outcome.CutAt, cutHolderNames(outcome.Holders, c.node.databaseLabel))
	}
	switch {
	case key == stopRemovalFailed:
		slog.Error(text)
	case over:
		slog.Warn(fmt.Sprintf("%s The log holds %s, over replication.log_max_bytes (%s); it grows until that ends.", text, logBytes(view.Bytes), logBytes(policy.MaxBytes)))
	default:
		slog.Info(text)
	}
}

// formatLogPassDone is the line of a pass that removed something.
func formatLogPassDone(outcome LogCutOutcome, retained storage.WALRetention, policy *LogPolicy) string {
	below := outcome.CutAt
	if outcome.Policy > 0 {
		below = min(below, outcome.Policy)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "log retention: removed %s (%s)", count(outcome.Removed, "segment"), logBytes(outcome.Bytes))
	if policy != nil {
		switch {
		case policy.Window > 0 && policy.MaxBytes > 0:
			fmt.Fprintf(&text, " older than %s or over %s", policy.Window, logBytes(policy.MaxBytes))
		case policy.Window > 0:
			fmt.Fprintf(&text, " older than %s", policy.Window)
		}
	}
	fmt.Fprintf(&text, ", below log sequence %d; the log now holds %s in %s.", below, logBytes(retained.Bytes), count(retained.Segments, "segment"))
	return text.String()
}

// keepsEverything reports a policy so large that it cannot bound the log: a window past a century and a cap past a
// petabyte are how an operator turns the automatic removal off.
func (p *LogPolicy) keepsEverything() bool {
	return p.Window > 100*365*24*time.Hour && p.MaxBytes > 1<<50
}

// bootSentence is the policy's part of the line the node logs after its boot replay; "" for a node with no policy.
func (p *LogPolicy) bootSentence() string {
	switch {
	case p == nil:
		return ""
	case p.keepsEverything():
		return "; the node keeps every record"
	case p.Window <= 0:
		return "; the node removes by itself everything nothing needs"
	}
	return fmt.Sprintf("; the node removes by itself what is older than %s or over %s once nothing needs it", p.Window, logBytes(p.MaxBytes))
}
