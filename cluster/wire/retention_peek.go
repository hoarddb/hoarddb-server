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

// The read-only cut point of the ring log (BUG-0829 cut C1, the bug-0829-c1-peek build record).
// Nothing here removes a segment or changes any state: it says how much of the log a cut could
// remove and what holds the rest. The cut point is the log below the position this node's own slots
// and the catch-ups it serves need. It is not by itself safe to remove: Node.open starts at
// min(VouchedFloor, lowest persisted cursor), and VouchedFloor is the floor of the last store sync,
// which can be below the cut point now, so a removal would first need a store sync; and the point
// ignores what the other copies of this node's pairs on other nodes have applied, which a removal
// would also have to check.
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
	// TermNoCursor is the scan start Node.open uses when no pair has recorded a log position:
	// the first record of the log.
	TermNoCursor LogTerm = "no-cursor"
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
	// ReclaimableSegments and ReclaimableBytes are what WAL.Truncate(CutAt-1) would remove.
	ReclaimableSegments int
	ReclaimableBytes    int64
	// Holders are the bounds equal to CutAt, at most three.
	Holders []LogHolder
	// OpenSeeds is the number of seeds this node is serving: they read a store snapshot, not
	// the log, so they are not a holder, but a cut should wait for them.
	OpenSeeds int
}

// cutPair is a held pair's tail cursor: the log sequence of the record at its applied position.
type cutPair struct {
	slot   uint16
	db     uint64
	cursor uint64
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

// computeLogCut is the cut point: the lowest of the synced tail + 1, the lowest hold, the lowest
// pin and the lowest non-zero pair cursor, the last read as Node.open reads it (1 when no pair
// has one). A pair whose cursor is 0 has no log record of its own and holds nothing. It is a pure
// function of its inputs and does O(pairs) work with no allocation per pair.
func computeLogCut(in logCutInputs) logCutPoint {
	lowestCursor := uint64(0)
	for _, pair := range in.pairs {
		if pair.cursor != 0 && (lowestCursor == 0 || pair.cursor < lowestCursor) {
			lowestCursor = pair.cursor
		}
	}
	cut := in.synced + 1
	if in.hold.found {
		cut = min(cut, in.hold.at)
	}
	if in.pinned {
		cut = min(cut, in.pin.Floor)
	}
	if lowestCursor == 0 {
		cut = 1
	} else {
		cut = min(cut, lowestCursor)
	}

	var holders []LogHolder
	if in.synced+1 == cut {
		holders = append(holders, LogHolder{Term: TermUnsynced, At: cut})
	}
	if in.hold.found && in.hold.at == cut {
		holders = append(holders, LogHolder{Term: TermHold, Slot: in.hold.slot, DB: in.hold.db, Boot: in.hold.boot, At: cut})
	}
	if in.pinned && in.pin.Floor == cut {
		holders = append(holders, LogHolder{Term: TermPin, Pin: in.pin.Kind, Slot: in.pin.Slot, DB: in.pin.DB, At: cut})
	}
	if lowestCursor == 0 {
		holders = append(holders, LogHolder{Term: TermNoCursor, At: cut})
	}
	if lowestCursor == cut {
		holders = append(holders, lowestPairs(in.pairs, cut, maxNamedHolders)...)
	}
	if len(holders) > maxNamedHolders {
		holders = holders[:maxNamedHolders]
	}
	return logCutPoint{at: cut, holders: holders}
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

// LogRetention reads the log's retention figures and the cut point. It is safe to call at any
// time: it deletes nothing and writes nothing.
//
// The pair views are read after the log floor, as logFloor.sample reads them in the order it
// does. One window remains and is documented in the build doc: every site that releases a pair's
// first-write hold does it inside PairSet.With, and With publishes the view only after its function
// returns, so a call that lands between the release and the publish sees neither the hold nor the
// cursor and names a cut point above that pair's first record. The sites are advance.go
// (advancer.AdvanceLocked's release after the commit, and the release in the abandon path at its
// top), reconcile.go (Reconciler.advanceLocked, the Floor.release at its end, the ring-mode path)
// and seedAwareAdvancer.PrepareLocked and AbandonLocked (seedpull_node.go), which reach the same
// releases. The report is then high by one pair for the length of a function return. It is a
// figure, not a deletion, and the cut that deletes must close the window (publish before release)
// before it acts on the number.
func (n *Node) LogRetention() (LogRetentionReport, error) {
	inputs := logCutInputs{synced: n.wal.SyncedSequence()}
	inputs.hold = n.floor.lowestHold()
	if pin, pinned := n.floors.lowest(); pinned {
		inputs.pin, inputs.pinned = pin, true
	}
	n.pairs.Held(func(slot uint16, db uint64) {
		inputs.pairs = append(inputs.pairs, cutPair{slot: slot, db: db, cursor: n.pairs.ReadView(slot, db).TailCursor})
	})
	cut := computeLogCut(inputs)

	retained, err := n.wal.RetentionView()
	if err != nil {
		return LogRetentionReport{}, fmt.Errorf("reading what the log retains: %w", err)
	}
	segments, bytes := retained.RemovableThrough(cut.at - 1)
	return LogRetentionReport{
		Retained: retained, LastSequence: n.wal.LastSequence(), CutAt: cut.at, ReclaimableSegments: segments, ReclaimableBytes: bytes,
		Holders: cut.holders, OpenSeeds: n.SeedPins(),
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

// formatLogRetention is the one sentence an operator reads about the log: how much it holds, how
// much can go, and what holds the rest.
func formatLogRetention(report LogRetentionReport, databaseName func(uint64) string) string {
	retained := report.Retained
	var text strings.Builder
	fmt.Fprintf(&text, "the log holds %s in %s (first log sequence %d", logBytes(retained.Bytes), count(retained.Segments, "segment"), retained.FirstSequence)
	if !retained.OldestModTime.IsZero() {
		fmt.Fprintf(&text, ", oldest segment written %s ago", time.Since(retained.OldestModTime).Round(time.Second))
	}
	fmt.Fprintf(&text, "); %s of it lies below the position this node's own slots and catch-ups still need", logBytes(report.ReclaimableBytes))
	if report.ReclaimableSegments > 0 {
		fmt.Fprintf(&text, " (%s)", count(report.ReclaimableSegments, "segment"))
	}
	if names := holderNames(report, databaseName); len(names) > 0 {
		fmt.Fprintf(&text, ", and the rest is held by %s", strings.Join(names, "; and by "))
	}
	if report.OpenSeeds > 0 {
		fmt.Fprintf(&text, "; %s being served now", count(report.OpenSeeds, "seed"))
	}
	text.WriteString(". This version removes no log segment by itself, so the disk is the only bound on the log; removing that part would also need a store sync and a check of the other copies of your buckets")
	return text.String()
}

// holderNames describes the holders worth naming. A log that holds no record is held by nothing:
// its synced tail and its missing cursors are only the start of the log, not news.
func holderNames(report LogRetentionReport, databaseName func(uint64) string) []string {
	var names []string
	for _, holder := range report.Holders {
		if report.LastSequence == 0 && (holder.Term == TermUnsynced || holder.Term == TermNoCursor) {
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
		return fmt.Sprintf("%s, whose last applied record is log sequence %d (it holds the log until it writes again)", pair, holder.At)
	case TermHold:
		if holder.Boot {
			return fmt.Sprintf("the boot replay, which still owes records from log sequence %d", holder.At)
		}
		return fmt.Sprintf("a first write in flight or failed on %s (log sequence %d)", pair, holder.At)
	case TermPin:
		return fmt.Sprintf("a %s being served for %s (from log sequence %d)", holder.Pin, pair, holder.At)
	case TermUnsynced:
		return fmt.Sprintf("records not yet synced to disk (from log sequence %d)", holder.At)
	default:
		return "the log's first record: no pair has recorded a log position yet, so the next start reads from the beginning"
	}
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
