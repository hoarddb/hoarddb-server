package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestRepairLogSummaryNamesTheEarlierAsideOnARerun pins the rerun summary:
// it names the first run's aside that holds the later segments and the new
// aside this run copied into, and counts every later segment.
func TestRepairLogSummaryNamesTheEarlierAsideOnARerun(t *testing.T) {
	firstAside := filepath.Join(t.TempDir(), "wal-repair-20261219T101500Z")
	currentAside := filepath.Join(t.TempDir(), "wal-repair-20261219T101501Z")
	text := repairLogSummary(storage.RepairResult{
		Segment:       "wal_00002.log",
		Offset:        24,
		LastGoodSeq:   10,
		LaterSegments: 2,
		AsideDir:      firstAside,
		DiscardedFile: filepath.Join(currentAside, "discarded.txt"),
		SkipThrough:   20,
	})
	for _, want := range []string{
		"moved 2 later segments",
		firstAside,
		currentAside,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("summary = %q, want it to name %q", text, want)
		}
	}
}
