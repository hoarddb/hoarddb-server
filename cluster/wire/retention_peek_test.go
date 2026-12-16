package wire

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

func TestTheCutPointIsTheLowestBoundOfEveryTerm(t *testing.T) {
	pairs := []cutPair{{slot: 1, db: 7, cursor: 50}, {slot: 2, db: 7, cursor: 30}, {slot: 3, db: 8, cursor: 90}}
	tests := []struct {
		name       string
		in         logCutInputs
		wantAt     uint64
		wantHolder LogHolder
	}{
		{
			name:       "the lowest pair that is not quiet holds the log",
			in:         logCutInputs{synced: 200, pairs: pairs},
			wantAt:     30,
			wantHolder: LogHolder{Term: TermPair, Slot: 2, DB: 7, At: 30},
		},
		{
			name:       "a first write in flight sits below every cursor",
			in:         logCutInputs{synced: 200, pairs: pairs, hold: logHold{found: true, at: 20, slot: 9, db: 7}},
			wantAt:     20,
			wantHolder: LogHolder{Term: TermHold, Slot: 9, DB: 7, At: 20},
		},
		{
			name:       "the boot replay holds the log without a pair",
			in:         logCutInputs{synced: 200, pairs: pairs, hold: logHold{found: true, boot: true, at: 12}},
			wantAt:     12,
			wantHolder: LogHolder{Term: TermHold, Boot: true, At: 12},
		},
		{
			name:       "records not yet synced are never removable",
			in:         logCutInputs{synced: 24, pairs: pairs},
			wantAt:     25,
			wantHolder: LogHolder{Term: TermUnsynced, At: 25},
		},
		{
			name:       "an open seed holds the floor below the pairs",
			in:         logCutInputs{synced: 200, pairs: pairs, pinned: true, pin: PinnedFloor{Kind: PinSeed, Slot: 4, DB: 9, Floor: 15}},
			wantAt:     15,
			wantHolder: LogHolder{Term: TermPin, Pin: PinSeed, Slot: 4, DB: 9, At: 15},
		},
		{
			name:       "a catch-up above the lowest busy pair does not bind",
			in:         logCutInputs{synced: 200, pairs: pairs, pinned: true, pin: PinnedFloor{Kind: PinCatchUp, Slot: 4, DB: 9, Floor: 45}},
			wantAt:     30,
			wantHolder: LogHolder{Term: TermPair, Slot: 2, DB: 7, At: 30},
		},
		{
			name:       "a quiet pair holds nothing",
			in:         logCutInputs{synced: 200, pairs: []cutPair{{slot: 1, db: 7, cursor: 20, quiet: true}, {slot: 2, db: 7, cursor: 60}}},
			wantAt:     60,
			wantHolder: LogHolder{Term: TermPair, Slot: 2, DB: 7, At: 60},
		},
		{
			name:       "with every pair quiet the synced tail is the bound",
			in:         logCutInputs{synced: 200, pairs: []cutPair{{slot: 1, db: 7, cursor: 20, quiet: true}}},
			wantAt:     201,
			wantHolder: LogHolder{Term: TermUnsynced, At: 201},
		},
		{
			name:       "a pair whose cursor is unknown holds nothing",
			in:         logCutInputs{synced: 200, pairs: []cutPair{{slot: 1, db: 7, cursor: 0}, {slot: 2, db: 7, cursor: 60}}},
			wantAt:     60,
			wantHolder: LogHolder{Term: TermPair, Slot: 2, DB: 7, At: 60},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := computeLogCut(tt.in)
			if got.at != tt.wantAt {
				t.Fatalf("the cut point is %d, want %d", got.at, tt.wantAt)
			}
			if len(got.holders) != 1 || got.holders[0] != tt.wantHolder {
				t.Errorf("holders = %+v, want exactly %+v", got.holders, tt.wantHolder)
			}
		})
	}
}

// The cut point of a log that holds nothing is 1, its synced tail + 1, and of several pairs that hold
// the log at one sequence at most three are named.
func TestTheCutPointOfAnEmptyLogAndOfTiedPairs(t *testing.T) {
	empty, _ := computeLogCut(logCutInputs{})
	if empty.at != 1 {
		t.Errorf("the cut point of an empty log is %d, want 1", empty.at)
	}

	tied, _ := computeLogCut(logCutInputs{synced: 99, pairs: []cutPair{
		{slot: 5, db: 2, cursor: 40}, {slot: 6, db: 2, cursor: 40}, {slot: 7, db: 2, cursor: 40}, {slot: 8, db: 2, cursor: 40}, {slot: 9, db: 2, cursor: 80},
	}})
	if tied.at != 40 {
		t.Fatalf("the cut point is %d, want 40", tied.at)
	}
	if len(tied.holders) != 3 {
		t.Errorf("a tie names %d holders, want at most 3: %+v", len(tied.holders), tied.holders)
	}
}

// peekNode is a node with a real log and pair set and nothing else: LogRetention reads only those,
// the log floor and the floor registry.
func peekNode(t *testing.T, entries int) (*Node, string) {
	t.Helper()
	logDir := t.TempDir()
	wal, err := storage.OpenWAL(logDir, nil)
	if err != nil {
		t.Fatalf("opening the log: %v", err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	wal.SetMaxSegmentBytes(150)
	payload := bytes.Repeat([]byte("x"), 64)
	for i := 0; i < entries; i++ {
		if _, err := wal.Append("b", storage.OpInsert, []byte(fmt.Sprintf("k%d", i)), payload); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	return &Node{wal: wal, floor: newLogFloor(wal), pairs: &cluster.PairSet{}}, logDir
}

// setTailCursor gives the pair a log cursor and a record appended above its applied position, so the
// pair is not quiet and holds the log at the cursor. A quiet pair holds nothing (T-C12).
func setTailCursor(n *Node, slot uint16, db uint64, cursor uint64) {
	n.pairs.With(slot, db, func(pair *cluster.Pair) {
		pair.TailCursor, pair.AppendedEpoch, pair.AppendedSeq = cursor, 1, pair.AppliedPos.Seq+1
	})
}

func TestTheReportNamesThePairThatHoldsTheLog(t *testing.T) {
	n, _ := peekNode(t, 8)
	setTailCursor(n, 3, 7, 3)
	setTailCursor(n, 4, 7, 6)

	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	if report.CutAt != 3 {
		t.Fatalf("CutAt = %d, want 3, the busy pair's cursor", report.CutAt)
	}
	if len(report.Holders) != 1 || report.Holders[0].Term != TermPair || report.Holders[0].Slot != 3 || report.Holders[0].DB != 7 {
		t.Fatalf("holders = %+v, want slot 3 of database 7", report.Holders)
	}
	if report.ReclaimableSegments != 1 || report.ReclaimableBytes <= 0 {
		t.Errorf("reclaimable = %d segments, %d bytes, want 1 segment (the one wholly below sequence 3 holds sequence 1)", report.ReclaimableSegments, report.ReclaimableBytes)
	}

	text := formatLogRetention(report, func(db uint64) string { return fmt.Sprintf("db%d", db) })
	for _, want := range []string{"slot 3 of database db7", "up to ", " of the log could be freed (1 segment)", "has a record in the log that is not applied yet", "8 segments", "Run 'touch ring/CUT_LOG_ONCE' under the data directory to free it once"} {
		if !strings.Contains(text, want) {
			t.Errorf("the report %q does not say %q", text, want)
		}
	}

	// The pair's cursor moves on: the floor rises to the next pair and the holder follows it.
	setTailCursor(n, 3, 7, 7)
	report, err = n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention after the pair advanced: %v", err)
	}
	if report.CutAt != 6 || len(report.Holders) != 1 || report.Holders[0].Slot != 4 {
		t.Errorf("after the advance CutAt = %d, holders = %+v, want 6 held by slot 4", report.CutAt, report.Holders)
	}
	if report.ReclaimableSegments != 4 {
		t.Errorf("reclaimable segments = %d, want 4 (sequences 1 to 4 are wholly below 6)", report.ReclaimableSegments)
	}
}

func TestTheReportNamesAnOpenSeed(t *testing.T) {
	n, _ := peekNode(t, 8)
	setTailCursor(n, 3, 7, 7)
	n.floors.add(func() []PinnedFloor {
		return []PinnedFloor{{Kind: PinSeed, Slot: 11, DB: 7, Floor: 2}}
	})

	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	if report.CutAt != 2 || len(report.Holders) != 1 || report.Holders[0].Pin != PinSeed || report.Holders[0].Slot != 11 {
		t.Fatalf("CutAt = %d, holders = %+v, want 2 held by the seed of slot 11", report.CutAt, report.Holders)
	}
	text := formatLogRetention(report, func(uint64) string { return "app" })
	if !strings.Contains(text, "seed") || !strings.Contains(text, "slot 11 of database app") {
		t.Errorf("the report %q does not name the open seed of slot 11 of database app", text)
	}
}

// appendTo appends entries to the node's log and waits for each to be synced.
func appendTo(t *testing.T, n *Node, entries int) {
	t.Helper()
	payload := bytes.Repeat([]byte("x"), 64)
	for i := 0; i < entries; i++ {
		if _, err := n.wal.Append("b", storage.OpInsert, []byte(fmt.Sprintf("h%d", i)), payload); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
}

// A first write in flight holds the log below every pair's cursor: its hold was registered before its
// record was appended, so it sits at the sequence that record will take.
func TestAFirstWriteInFlightHoldsTheLogAndIsNamed(t *testing.T) {
	n, _ := peekNode(t, 0)
	if !n.floor.hold(pairKey{slot: 9, db: 7}) {
		t.Fatal("the hold was not added")
	}
	appendTo(t, n, 8)
	setTailCursor(n, 3, 7, 5)

	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	want := LogHolder{Term: TermHold, Slot: 9, DB: 7, At: 1}
	if report.CutAt != 1 || len(report.Holders) != 1 || report.Holders[0] != want {
		t.Errorf("CutAt = %d, holders = %+v, want 1 held by %+v", report.CutAt, report.Holders, want)
	}
}

// The boot hold has no pair, and on a tie with a first-write hold it is the one named (lowestHold).
func TestTheBootHoldIsNamedAndKeptOnATie(t *testing.T) {
	n, _ := peekNode(t, 0)
	n.floor.hold(pairKey{slot: 9, db: 7})
	appendTo(t, n, 8)
	setTailCursor(n, 3, 7, 5)

	n.floor.holdBoot(3)
	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	if report.CutAt != 1 || report.Holders[0].Slot != 9 || report.Holders[0].Boot {
		t.Fatalf("with the first-write hold at 1 and the boot hold at 3: CutAt = %d, holders = %+v, want the first write", report.CutAt, report.Holders)
	}

	n.floor.holdBoot(1)
	if report, err = n.logFigures(); err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	if report.CutAt != 1 || !report.Holders[0].Boot {
		t.Errorf("on a tie at 1: CutAt = %d, holders = %+v, want the boot hold kept", report.CutAt, report.Holders)
	}

	n.floor.release(pairKey{slot: 9, db: 7})
	n.floor.holdBoot(2)
	if report, err = n.logFigures(); err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	want := LogHolder{Term: TermHold, Boot: true, At: 2}
	if report.CutAt != 2 || len(report.Holders) != 1 || report.Holders[0] != want {
		t.Errorf("boot hold alone: CutAt = %d, holders = %+v, want %+v", report.CutAt, report.Holders, want)
	}
}

// A record appended and not yet synced is never removable, whatever the pairs say.
func TestAnUnsyncedRecordHoldsTheLog(t *testing.T) {
	n, _ := peekNode(t, 3)
	for i := 0; i < 2; i++ {
		if _, err := n.wal.AppendUnsyncedFrom("b", storage.OpInsert, []byte(fmt.Sprintf("u%d", i)), []byte("v"), storage.WALOrigin{Kind: storage.WALOriginOwn}); err != nil {
			t.Fatalf("appending without a sync: %v", err)
		}
	}
	if synced, last := n.wal.SyncedSequence(), n.wal.LastSequence(); synced != 3 || last != 5 {
		t.Fatalf("SCENARIO NOT REACHED: synced %d, last %d, want 3 and 5", synced, last)
	}
	setTailCursor(n, 3, 7, 5)

	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	want := LogHolder{Term: TermUnsynced, At: 4}
	if report.CutAt != 4 || len(report.Holders) != 1 || report.Holders[0] != want {
		t.Errorf("CutAt = %d, holders = %+v, want 4 held by %+v", report.CutAt, report.Holders, want)
	}
}

// The peek is a read: the log's files and the pairs' state are the same after it.
func TestThePeekRemovesNothing(t *testing.T) {
	n, logDir := peekNode(t, 8)
	setTailCursor(n, 3, 7, 6)
	listing := func() []string {
		entries, err := os.ReadDir(logDir)
		if err != nil {
			t.Fatalf("reading the log directory: %v", err)
		}
		var names []string
		for _, entry := range entries {
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("stat %s: %v", entry.Name(), err)
			}
			names = append(names, fmt.Sprintf("%s %d %d", entry.Name(), info.Size(), info.ModTime().UnixNano()))
		}
		return names
	}
	before, pairBefore := listing(), n.pairs.Snapshot(3, 7)
	report, err := n.logFigures()
	if err != nil {
		t.Fatalf("LogRetention: %v", err)
	}
	if report.ReclaimableSegments == 0 {
		t.Fatal("nothing is reclaimable in this log, so the test would prove nothing")
	}
	if after := listing(); !slices.Equal(before, after) {
		t.Errorf("the log directory changed:\nbefore: %v\nafter:  %v", before, after)
	}
	if pairAfter := n.pairs.Snapshot(3, 7); pairAfter != pairBefore {
		t.Errorf("the pair changed: %+v then %+v", pairBefore, pairAfter)
	}
}
