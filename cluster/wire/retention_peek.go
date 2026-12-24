package wire

import (
	"cmp"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The read-only figures of the ring log (BUG-0829, with the armed cut's rule). Nothing here removes a segment
// or changes any state: it says how much of the log an armed cut (CUT_LOG_ONCE) could remove and what holds
// the rest. The cut point is computed by the cut's own rule, armedCutPoint, over each pair's published view,
// so a quiet pair does not hold it. The figure is an upper bound: the cut also asks the other copies of this
// node's slots, which a figure read on every scrape does not.
//
// Cost: one pass over the held pairs, one directory listing and, per segment, a three-read look
// at its first entry. Nothing is per bucket, per document or per store, and no metric is per
// bucket or per pair. A membership change adds no work here.
//
// Lock order: this takes no pair lock and no lock across I/O. It reads, in this order, the
// log's synced sequence (syncMu), the log floor (logFloor.mu, one pass), the floor registry
// (its mu to copy the sources, then each source's own mu, for the catch-up pins), each held
// pair's published view (the set's read lock to list the keys, then that entry's viewMu for a
// struct copy; the order PairSet.ReadView itself uses) and the log's directory (WAL.mu, for one
// listing, as every reader's snapshot does). No lock is held while another is taken.

// LogTerm names which bound sets the cut point.
type LogTerm string

const (
	// TermUnsynced is the log's synced sequence + 1: records past it may still be lost to a
	// power cut and are not yet the store's to depend on.
	TermUnsynced LogTerm = "unsynced"
	// TermHold is a first write in flight or failed, or the boot replay still owing records.
	TermHold LogTerm = "hold"
	// TermPair is a held pair whose applied record is at the cursor.
	TermPair LogTerm = "pair"
	// TermPin is a catch-up or a seed being served, which reads the log from its pin.
	TermPin LogTerm = "pin"
)

// maxNamedHolders bounds how many tied holders a report names.
const maxNamedHolders = 3

// LogHolder is one bound that sets the cut point.
type LogHolder struct {
	Term LogTerm
	// Slot and DB name the pair for TermPair, TermPin and the first-write kind of TermHold.
	Slot uint16
	DB   uint64
	// Boot is set for the boot replay's hold, which has no pair.
	Boot bool
	// Pin says what a TermPin is, a catch-up or a seed.
	Pin PinKind
	// At is the log sequence the holder needs kept.
	At uint64
}

// LogRetentionReport is what a node can say about its log without touching it.
type LogRetentionReport struct {
	Retained storage.WALRetention
	// LastSequence is the last sequence the log has given, 0 for a log that never held a record.
	LastSequence uint64
	// CutAt is the lowest log sequence a cut must keep.
	CutAt uint64
	// ReclaimableSegments and ReclaimableBytes are what WAL.Truncate(CutAt-1) would remove. They are an upper
	// bound: what a cut could remove if no copy is behind.
	ReclaimableSegments int
	ReclaimableBytes    int64
	// Holders are the bounds equal to CutAt, at most three. A pair is one only when it is not quiet.
	Holders []LogHolder
	// OpenSeeds is the number of seeds this node is serving: they read a store snapshot, not
	// the log, so they are not a holder, but a cut should wait for them.
	OpenSeeds int
	// Refusal is the reason an armed cut would not run now, from the checks that need no pair lock and no peer
	// (the cluster version, the committed state, a member down, an open seed, a slot that is not ready); "" when
	// none holds. A copy that is behind is not looked for: that needs the network.
	Refusal string
	// Policy is the node's automatic log retention, nil when it runs none.
	Policy *LogPolicy
	// QuietPassed is the number of held pairs with a cursor that do not hold the cut point because they are idle.
	QuietPassed int
}

// cutPair is a held pair's tail cursor, the log sequence of the record at its applied position, and whether
// the quiet rule passes the pair over (pairQuiet).
type cutPair struct {
	slot   uint16
	db     uint64
	cursor uint64
	quiet  bool
}

// logHold is the lowest hold of the log floor and what it is for.
type logHold struct {
	at    uint64
	slot  uint16
	db    uint64
	boot  bool
	found bool
}

// logCutInputs is everything the cut point is computed from, read once.
type logCutInputs struct {
	synced uint64
	hold   logHold
	pin    PinnedFloor
	pinned bool
	pairs  []cutPair
}

type logCutPoint struct {
	at      uint64
	holders []LogHolder
}

// computeLogCut is the cut point of the figures. It is the armed cut's own rule, armedCutPoint, over inputs
// read without a pair lock, so one function decides K for the figure and for the cut. A pair with no cursor has
// no log record of its own and holds nothing, and neither does a quiet one.
func computeLogCut(in logCutInputs) (cut logCutPoint, quietPassed int) {
	sample := cutSample{synced: in.synced, hold: in.hold, pin: in.pin, pinned: in.pinned}
	for _, pair := range in.pairs {
		if pair.cursor != 0 {
			sample.pairs = append(sample.pairs, sampledPair{slot: pair.slot, db: pair.db, cursor: pair.cursor, quiet: pair.quiet})
		}
	}
	return armedCutPoint(sample)
}

// lowestPairs returns up to limit pairs whose cursor is cursor, the smallest (database, slot)
// first, so the same log names the same pairs on every call. It keeps a list of at most limit
// pairs, never one entry per pair.
func lowestPairs(pairs []cutPair, cursor uint64, limit int) []LogHolder {
	chosen := make([]cutPair, 0, limit)
	order := func(a, b cutPair) int { return cmp.Or(cmp.Compare(a.db, b.db), cmp.Compare(a.slot, b.slot)) }
	for _, pair := range pairs {
		if pair.cursor != cursor {
			continue
		}
		at, _ := slices.BinarySearchFunc(chosen, pair, order)
		if at >= limit {
			continue
		}
		chosen = slices.Insert(chosen, at, pair)
		if len(chosen) > limit {
			chosen = chosen[:limit]
		}
	}
	holders := make([]LogHolder, len(chosen))
	for i, pair := range chosen {
		holders[i] = LogHolder{Term: TermPair, Slot: pair.slot, DB: pair.db, At: cursor}
	}
	return holders
}

// LogRetention reads the log's retention figures, the cut point and the reason a cut would not run now. It
// is safe to call at any time: it deletes nothing and writes nothing.
//
// It reads each pair's published view and takes no pair lock, where the cut itself reads every pair under its
// lock: a scrape must not wait for the pairs' writes. The view can be one function return behind the pair (a
// first write releases its log-floor hold inside PairSet.With and the view is published after that function
// returns), so the figure can be high by one pair for that long. It is a figure; the cut samples under the
// locks before it removes anything.
func (n *Node) LogRetention() (LogRetentionReport, error) {
	report, err := n.logFigures()
	if err != nil {
		return LogRetentionReport{}, err
	}
	report.Refusal = n.cheapRefusal()
	report.Policy = n.cfg.LogPolicy
	return report, nil
}

// logFigures is LogRetention without the refusal: what the log, the log floor, the pins and the pairs say.
func (n *Node) logFigures() (LogRetentionReport, error) {
	inputs := logCutInputs{synced: n.wal.SyncedSequence()}
	inputs.hold = n.floor.lowestHold()
	if pin, pinned := n.floors.lowest(); pinned {
		inputs.pin, inputs.pinned = pin, true
	}
	n.pairs.Held(func(slot uint16, db uint64) {
		view := n.pairs.ReadView(slot, db)
		inputs.pairs = append(inputs.pairs, cutPair{slot: slot, db: db, cursor: view.TailCursor, quiet: pairQuiet(&view)})
	})
	cut, quietPassed := computeLogCut(inputs)

	retained, err := n.wal.RetentionView()
	if err != nil {
		return LogRetentionReport{}, fmt.Errorf("reading what the log retains: %w", err)
	}
	segments, bytes := retained.RemovableThrough(cut.at - 1)
	return LogRetentionReport{
		Retained: retained, LastSequence: n.wal.LastSequence(), CutAt: cut.at, ReclaimableSegments: segments, ReclaimableBytes: bytes,
		Holders: cut.holders, OpenSeeds: n.SeedPins(), QuietPassed: quietPassed,
	}, nil
}

// logRetentionAtBoot says once, after the boot replay, what the log holds. The open does not fail
// on it: a report that cannot be read is a warning, never a node that will not start.
func (n *Node) logRetentionAtBoot() {
	report, err := n.LogRetention()
	if err != nil {
		slog.Warn("could not read what the log retains: " + err.Error() + ". Check that ring/wal under the data directory exists and is readable by the user the server runs as; the node is serving as usual")
		return
	}
	slog.Info(formatLogRetention(report, n.databaseLabel) + ".")
}

// databaseLabel is a database's name for an operator, or its id when the name is not known.
func (n *Node) databaseLabel(db uint64) string {
	if n.topology != nil {
		if name, ok := n.topology.DatabaseName(db); ok {
			return name
		}
	}
	return fmt.Sprintf("#%d", db)
}

// formatLogRetention is what an operator reads about the log: how much it holds, how much an armed cut could
// free, what holds the rest, and either why a cut would not run now or how to arm one.
func formatLogRetention(report LogRetentionReport, databaseName func(uint64) string) string {
	retained := report.Retained
	var text strings.Builder
	fmt.Fprintf(&text, "the log holds %s in %s (first log sequence %d", logBytes(retained.Bytes), count(retained.Segments, "segment"), retained.FirstSequence)
	if !retained.OldestModTime.IsZero() {
		fmt.Fprintf(&text, ", oldest segment written %s ago", time.Since(retained.OldestModTime).Round(time.Second))
	}
	fmt.Fprintf(&text, "); up to %s of the log could be freed", logBytes(report.ReclaimableBytes))
	if report.ReclaimableSegments > 0 {
		fmt.Fprintf(&text, " (%s)", count(report.ReclaimableSegments, "segment"))
	}
	if names := holderNames(report, databaseName); len(names) > 0 {
		fmt.Fprintf(&text, ", and the rest is held by %s", strings.Join(names, "; and by "))
	}
	if report.OpenSeeds > 0 {
		fmt.Fprintf(&text, "; %s being served now", count(report.OpenSeeds, "seed"))
	}
	// With nothing to free there is no cut to offer or to explain: a node's first start would otherwise be told
	// to finalize a cluster it has not formed yet.
	switch {
	case report.ReclaimableSegments == 0:
	case report.Refusal != "":
		fmt.Fprintf(&text, ", but a cut would not run now: %s", strings.TrimSuffix(strings.TrimPrefix(report.Refusal, cutNotRun), "."))
	default:
		text.WriteString(". Run 'touch ring/CUT_LOG_ONCE' under the data directory to free it once")
	}
	text.WriteString(report.Policy.bootSentence())
	return text.String()
}

// holderNames describes the holders worth naming. A log that holds no record is held by nothing: its synced
// tail is only the start of the log, not news.
func holderNames(report LogRetentionReport, databaseName func(uint64) string) []string {
	var names []string
	for _, holder := range report.Holders {
		if report.LastSequence == 0 && holder.Term == TermUnsynced {
			continue
		}
		names = append(names, describeHolder(holder, databaseName))
	}
	return names
}

func describeHolder(holder LogHolder, databaseName func(uint64) string) string {
	pair := fmt.Sprintf("slot %d of database %s", holder.Slot, databaseName(holder.DB))
	switch holder.Term {
	case TermPair:
		// Only a pair that is not quiet holds the log: its replay is owed, or a record of it was appended and
		// its step did not commit.
		return fmt.Sprintf("%s, whose last applied record is log sequence %d and which has a record in the log that is not applied yet (if it stays so, a write to the slot or a restart replays it)", pair, holder.At)
	case TermHold:
		if holder.Boot {
			return fmt.Sprintf("the boot replay, which still owes records from log sequence %d", holder.At)
		}
		return fmt.Sprintf("a first write in flight or failed on %s (log sequence %d)", pair, holder.At)
	case TermPin:
		return fmt.Sprintf("a %s being served for %s (from log sequence %d)", holder.Pin, pair, holder.At)
	}
	return fmt.Sprintf("records not yet synced to disk (from log sequence %d)", holder.At)
}

// logBytes writes a size the way an operator reads a log: 7.8 GiB, 64.0 MiB, 900 bytes.
func logBytes(size int64) string {
	switch {
	case size >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(size)/(1<<30))
	case size >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(size)/(1<<20))
	case size >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(size)/(1<<10))
	}
	return fmt.Sprintf("%d bytes", size)
}

func count(n int, noun string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", noun)
	}
	return fmt.Sprintf("%d %ss", n, noun)
}
