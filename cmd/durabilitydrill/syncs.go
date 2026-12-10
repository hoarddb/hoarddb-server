package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// What one sync_database call came to. Only "confirmed" covers writes: a call that returned an
// error, was cut off by the kill or passed its deadline may or may not have reached the disk, so
// it promises nothing.
const (
	syncConfirmed = "confirmed"
	syncFailed    = "failed"
)

const syncsHeader = "round,sync,outcome,detail,marks"

// syncRow is one sync_database call the drill sent. Marks holds, per writer, the highest seq
// that writer had been answered "applied" for before the call was sent: every acknowledged write
// of that writer up to and including it was acknowledged before the sync started.
type syncRow struct {
	Round   int
	Sync    int
	Outcome string
	Detail  string
	Marks   map[int]int64
}

// ackMarks tracks, per writer, the highest acknowledged seq. A writer updates its own slot after
// it has read the "applied" answer, and the syncer reads all slots before it sends a sync, so a
// mark never runs ahead of an answer the client had in hand.
type ackMarks struct {
	high []atomic.Int64
}

func newAckMarks(writers int) *ackMarks {
	marks := &ackMarks{high: make([]atomic.Int64, writers)}
	for writer := range marks.high {
		marks.high[writer].Store(-1)
	}
	return marks
}

func (marks *ackMarks) record(writer int, seq int64) {
	marks.high[writer].Store(seq)
}

// snapshot returns the writers that have an acknowledged write, with their highest acked seq.
func (marks *ackMarks) snapshot() map[int]int64 {
	taken := map[int]int64{}
	for writer := range marks.high {
		if seq := marks.high[writer].Load(); seq >= 0 {
			taken[writer] = seq
		}
	}
	return taken
}

// encodeMarks writes marks as "writer:seq" pairs joined by ";", writers in order.
func encodeMarks(marks map[int]int64) string {
	writers := make([]int, 0, len(marks))
	for writer := range marks {
		writers = append(writers, writer)
	}
	sort.Ints(writers)
	pairs := make([]string, 0, len(writers))
	for _, writer := range writers {
		pairs = append(pairs, strconv.Itoa(writer)+":"+strconv.FormatInt(marks[writer], 10))
	}
	return strings.Join(pairs, ";")
}

func decodeMarks(text string) (map[int]int64, error) {
	marks := map[int]int64{}
	if text == "" {
		return marks, nil
	}
	for _, pair := range strings.Split(text, ";") {
		writerText, seqText, found := strings.Cut(pair, ":")
		writer, writerErr := strconv.Atoi(writerText)
		seq, seqErr := strconv.ParseInt(seqText, 10, 64)
		if !found || writerErr != nil || seqErr != nil || writer < 0 || seq < 0 {
			return nil, fmt.Errorf("%q is not a writer:seq pair", pair)
		}
		marks[writer] = seq
	}
	return marks, nil
}

// writeSyncs writes the sync ledger as CSV, with the header first when header is set.
func writeSyncs(out io.Writer, rows []syncRow, header bool) error {
	records := [][]string{}
	if header {
		records = append(records, strings.Split(syncsHeader, ","))
	}
	for _, row := range rows {
		records = append(records, []string{strconv.Itoa(row.Round), strconv.Itoa(row.Sync), row.Outcome, row.Detail, encodeMarks(row.Marks)})
	}
	return writeRecords(out, records, "the sync ledger")
}

// readSyncs parses a sync ledger. An outcome it does not know is refused, so a damaged file
// cannot turn a failed sync into a confirmed one.
func readSyncs(in io.Reader) ([]syncRow, error) {
	records, err := readCSV(in, syncsHeader, 5)
	if err != nil {
		return nil, fmt.Errorf("reading the sync ledger: %w", err)
	}
	rows := make([]syncRow, 0, len(records))
	for line, record := range records {
		round, roundErr := strconv.Atoi(record[0])
		number, numberErr := strconv.Atoi(record[1])
		if err := errors.Join(roundErr, numberErr); err != nil {
			return nil, fmt.Errorf("sync ledger row %d (%s): %w", line+2, strings.Join(record, ","), err)
		}
		if record[2] != syncConfirmed && record[2] != syncFailed {
			return nil, fmt.Errorf("sync ledger row %d: outcome %q is neither %q nor %q", line+2, record[2], syncConfirmed, syncFailed)
		}
		marks, err := decodeMarks(record[4])
		if err != nil {
			return nil, fmt.Errorf("sync ledger row %d: marks: %w", line+2, err)
		}
		rows = append(rows, syncRow{Round: round, Sync: number, Outcome: record[2], Detail: record[3], Marks: marks})
	}
	return rows, nil
}

func loadSyncs(path string) ([]syncRow, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening the sync ledger: %w", err)
	}
	defer func() { _ = file.Close() }() // read-only: a close error loses nothing
	return readSyncs(file)
}

// coveredWrites returns the ids of the acknowledged writes a confirmed sync covers: those a
// writer had been answered "applied" for before the sync was sent. A confirmed sync whose mark
// names a write the ledger does not hold as acknowledged is an error: the two files do not
// belong together, and judging them would let a lost ledger row hide a lost write.
func coveredWrites(rows []ledgerRow, syncs []syncRow) (map[string]bool, error) {
	type writerKey struct{ round, writer int }
	highest := map[writerKey]int64{}
	for _, row := range syncs {
		if row.Outcome != syncConfirmed {
			continue
		}
		for writer, seq := range row.Marks {
			key := writerKey{row.Round, writer}
			if previous, known := highest[key]; !known || seq > previous {
				highest[key] = seq
			}
		}
	}
	covered := map[string]bool{}
	named := map[writerKey]bool{}
	for _, row := range rows {
		key := writerKey{row.Round, row.Writer}
		limit, marked := highest[key]
		if !marked || row.Outcome != outcomeAcked || row.Seq > limit {
			continue
		}
		covered[row.ID] = true
		if row.Seq == limit {
			named[key] = true
		}
	}
	for key, limit := range highest {
		if !named[key] {
			return nil, fmt.Errorf("a confirmed sync says writer %d of round %d had write %s acknowledged, and the ledger does not hold it as acknowledged; the ledger and the sync ledger are from different runs or one is damaged. Start again with new --ledger and --syncs files", key.writer, key.round, drillID(key.round, key.writer, limit))
		}
	}
	return covered, nil
}

// syncCounts tallies a sync ledger.
func syncCounts(syncs []syncRow) (sent, confirmed, failed int) {
	for _, row := range syncs {
		sent++
		if row.Outcome == syncConfirmed {
			confirmed++
		} else {
			failed++
		}
	}
	return sent, confirmed, failed
}

// applySyncs adds the sync verdict to a report: every write covered by a confirmed sync must be
// present, whatever the buffered prefix rule allows for the writes after the last sync.
func applySyncs(found *report, rows []ledgerRow, syncs []syncRow, seen observations) error {
	covered, err := coveredWrites(rows, syncs)
	if err != nil {
		return err
	}
	found.SyncJudged = true
	found.SyncsSent, found.SyncsConfirmed, found.SyncsFailed = syncCounts(syncs)
	found.Covered = len(covered)
	for _, row := range rows {
		if covered[row.ID] && seen.Gets[row.ID] == stateAbsent {
			found.CoveredMissing = append(found.CoveredMissing, row.ID)
		}
	}
	sort.Strings(found.CoveredMissing)
	return nil
}

// runSyncer calls SyncDatabase every interval until ctx ends or the connection is lost, and
// returns a row per call. The marks are read before each call is sent. A call cut off by the
// kill is a failed row, never a confirmed one.
func runSyncer(ctx context.Context, node *target, round int, interval time.Duration, marks *ackMarks) []syncRow {
	client, err := node.dial(ctx)
	if err != nil {
		return nil // no sync was sent
	}
	defer func() { _ = client.Close() }() // every answer that will come has been read
	var rows []syncRow
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for number := 1; ; number++ {
		select {
		case <-ctx.Done():
			return rows
		case <-ticker.C:
		}
		covered := marks.snapshot()
		requestCtx, cancel := context.WithTimeout(ctx, 6*node.timeout)
		answer, err := client.SyncDatabase(requestCtx, node.database)
		cancel()
		row := syncRow{Round: round, Sync: number, Marks: covered}
		switch {
		case err != nil:
			row.Outcome, row.Detail = syncFailed, errorCode(err)
		case answer.SyncedNodes < 1:
			row.Outcome, row.Detail = syncFailed, "no member confirmed"
		default:
			row.Outcome = syncConfirmed
		}
		rows = append(rows, row)
		if err != nil && !isRefusal(err) {
			return rows // the connection is gone or the deadline passed: the server was killed
		}
	}
}
