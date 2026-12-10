package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// syncFixtureRows is one writer's five acknowledged writes and one with no answer.
func syncFixtureRows() []ledgerRow {
	rows := make([]ledgerRow, 0, 6)
	for seq := int64(0); seq < 5; seq++ {
		rows = append(rows, ledgerRow{Round: 1, Writer: 0, Seq: seq, ID: drillID(1, 0, seq), Outcome: outcomeAcked})
	}
	return append(rows, ledgerRow{Round: 1, Writer: 0, Seq: 5, ID: drillID(1, 0, 5), Outcome: outcomeUnknown, Detail: "CONN"})
}

func syncFixtureSeen(rows []ledgerRow, absent ...string) observations {
	seen := observations{Gets: map[string]string{}, Listed: map[string]int{}, ServerCount: -1}
	for _, row := range rows {
		seen.Gets[row.ID] = statePresent
		seen.Listed[row.ID] = 1
	}
	// The write with no answer did not land, so a lost tail is a clean suffix.
	for _, id := range append([]string{drillID(1, 0, 5)}, absent...) {
		seen.Gets[id] = stateAbsent
		delete(seen.Listed, id)
	}
	return seen
}

func judgeWithSyncs(t *testing.T, rows []ledgerRow, syncs []syncRow, seen observations) report {
	t.Helper()
	found, err := judge(rows, seen)
	if err != nil {
		t.Fatal(err)
	}
	found.Buffered = true
	found.Gaps = prefixGaps(rows, seen)
	if err := applySyncs(&found, rows, syncs, seen); err != nil {
		t.Fatal(err)
	}
	return found
}

// TestTheSyncJudgeFailsOnAWriteLostAfterAConfirmedSync is the rig leg's verdict: a buffered
// database may lose the tail after the last sync, never a write acknowledged before a sync that
// returned success.
func TestTheSyncJudgeFailsOnAWriteLostAfterAConfirmedSync(t *testing.T) {
	rows := syncFixtureRows()
	confirmedAtTwo := []syncRow{{Round: 1, Sync: 1, Outcome: syncConfirmed, Marks: map[int]int64{0: 2}}}
	tests := []struct {
		name     string
		syncs    []syncRow
		absent   []string
		wantFail bool
		covered  int
	}{
		{"lost tail after the sync", confirmedAtTwo, []string{"r1-w0-3", "r1-w0-4"}, false, 3},
		{"a covered write lost", confirmedAtTwo, []string{"r1-w0-1", "r1-w0-2", "r1-w0-3", "r1-w0-4"}, true, 3},
		{"the last covered write lost alone", confirmedAtTwo, []string{"r1-w0-2", "r1-w0-3", "r1-w0-4"}, true, 3},
		{"a failed sync covers nothing", []syncRow{
			{Round: 1, Sync: 1, Outcome: syncConfirmed, Marks: map[int]int64{0: 1}},
			{Round: 1, Sync: 2, Outcome: syncFailed, Detail: "CONN", Marks: map[int]int64{0: 4}},
		}, []string{"r1-w0-2", "r1-w0-3", "r1-w0-4"}, false, 2},
		{"no confirmed sync proves nothing", []syncRow{{Round: 1, Sync: 1, Outcome: syncFailed, Detail: "TIMEOUT"}}, nil, true, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			found := judgeWithSyncs(t, rows, test.syncs, syncFixtureSeen(rows, test.absent...))
			if got := len(found.failures()) > 0; got != test.wantFail {
				t.Fatalf("failed = %v, want %v:\n%s", got, test.wantFail, found.text())
			}
			if found.Covered != test.covered {
				t.Fatalf("covered = %d, want %d", found.Covered, test.covered)
			}
		})
	}
}

func TestTheSyncReportPrintsTheCounts(t *testing.T) {
	rows := syncFixtureRows()
	syncs := []syncRow{
		{Round: 1, Sync: 1, Outcome: syncConfirmed, Marks: map[int]int64{0: 2}},
		{Round: 1, Sync: 2, Outcome: syncFailed, Detail: "CONN", Marks: map[int]int64{0: 4}},
	}
	text := judgeWithSyncs(t, rows, syncs, syncFixtureSeen(rows, "r1-w0-1")).text()
	counts := map[string]int{"syncs sent": 2, "syncs confirmed": 1, "syncs failed": 1, "covered by a sync": 3, "covered and missing": 1}
	wants := []string{"RESULT FAIL"}
	for name, count := range counts {
		wants = append(wants, fmt.Sprintf("%-25s %d", name, count))
	}
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Errorf("report lacks %q:\n%s", want, text)
		}
	}
}

func TestASyncLedgerThatDisagreesWithTheLedgerIsRefused(t *testing.T) {
	rows := syncFixtureRows()
	for name, mark := range map[string]int64{"beyond the ledger": 9, "an unknown write": 5} {
		_, err := coveredWrites(rows, []syncRow{{Round: 1, Sync: 1, Outcome: syncConfirmed, Marks: map[int]int64{0: mark}}})
		if err == nil {
			t.Errorf("%s: a mark the ledger does not hold as acknowledged was accepted", name)
		}
	}
}

func TestTheSyncLedgerRoundTripsAndRefusesAnUnknownOutcome(t *testing.T) {
	want := []syncRow{
		{Round: 2, Sync: 1, Outcome: syncConfirmed, Marks: map[int]int64{0: 7, 3: 11}},
		{Round: 2, Sync: 2, Outcome: syncFailed, Detail: "CONN", Marks: map[int]int64{}},
	}
	var buffer bytes.Buffer
	if err := writeSyncs(&buffer, want, true); err != nil {
		t.Fatal(err)
	}
	got, err := readSyncs(&buffer)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Marks[3] != 11 || got[1].Outcome != syncFailed || got[1].Detail != "CONN" {
		t.Fatalf("round trip gave %+v", got)
	}
	if _, err := readSyncs(strings.NewReader(syncsHeader + "\n1,1,maybe,,0:1\n")); err == nil {
		t.Fatal("an outcome that is neither confirmed nor failed was accepted")
	}
}
