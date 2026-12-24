package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/internal/repofile"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestRepairLogPathRefusalsNameTheCommand pins the refusals RepairRingLog
// gives before it takes the lock: each names the path that is wrong, says
// nothing was changed, and ends with the exact command to run once it is
// fixed, so an operator who mistyped the data directory is not left guessing.
func TestRepairLogPathRefusalsNameTheCommand(t *testing.T) {
	const at = "wal_00001.log:24"
	const command = "then run the same command again: hoarddb-server -repair-log " + at
	cases := []struct {
		name   string
		layout func(t *testing.T, dataDir string)
		wants  []string
	}{
		{
			name:   "ring directory missing",
			layout: func(t *testing.T, dataDir string) {},
			wants:  []string{"does not exist", "storage.data_dir", "nothing was changed", command},
		},
		{
			name: "ring path is a file",
			layout: func(t *testing.T, dataDir string) {
				if err := os.WriteFile(filepath.Join(dataDir, ringDirName), []byte("x"), 0o600); err != nil {
					t.Fatalf("writing a file where the ring directory goes: %v", err)
				}
			},
			wants: []string{"is not a directory", "storage.data_dir", "nothing was changed", command},
		},
		{
			name: "log path is a file",
			layout: func(t *testing.T, dataDir string) {
				ringDir := filepath.Join(dataDir, ringDirName)
				if err := os.Mkdir(ringDir, 0o700); err != nil {
					t.Fatalf("creating the ring directory: %v", err)
				}
				if err := os.WriteFile(filepath.Join(ringDir, ringLogDirName), []byte("x"), 0o600); err != nil {
					t.Fatalf("writing a file where the log directory goes: %v", err)
				}
			},
			wants: []string{"is not a directory", "nothing was changed", command},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.Storage.DataDir = t.TempDir()
			tc.layout(t, cfg.Storage.DataDir)
			err := RepairRingLog(cfg, at, nil)
			if err == nil {
				t.Fatal("RepairRingLog accepted a data directory with no usable log")
			}
			for _, want := range tc.wants {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("RepairRingLog error = %q, want it to contain %q", err, want)
				}
			}
		})
	}
}

// pageExampleRepair is the repair the user page's summary example describes:
// 212 whole entries and one 77-byte unreadable run discarded after sequence
// 9811201, in one aside directory.
func pageExampleRepair() storage.RepairResult {
	aside := "/var/lib/hoarddb/ring/wal-repair-20261219T101500Z"
	repaired := storage.RepairResult{
		Segment:       "wal_00014.log",
		Offset:        66925270,
		LastGoodSeq:   9811201,
		AsideDir:      aside,
		DiscardedFile: aside + "/discarded.txt",
		SkipThrough:   9811420,
		// The counts, not the bounded Frames and Runs, are what the summary
		// reads (BUG-1265).
		DiscardedFrames:   212,
		FirstDiscardedSeq: 9811203,
		LastDiscardedSeq:  9811414,
		UnreadableBytes:   77,
	}
	return repaired
}

// TestRepairLogSummarySaysWhatWasKeptAndWhatToRunNext pins the summary to the
// four things an operator needs after a data-losing command: what was cut,
// what was kept, where the copies are, and how to start the node.
func TestRepairLogSummarySaysWhatWasKeptAndWhatToRunNext(t *testing.T) {
	text := repairLogSummary(pageExampleRepair())
	for _, want := range []string{
		"cut wal_00014.log at offset 66925270, after sequence 9811201 (every entry up to it is kept)",
		"discarded 212 whole entries (sequences 9811203 to 9811414) and 77 unreadable bytes",
		"are in /var/lib/hoarddb/ring/wal-repair-20261219T101500Z/ (keep them until the node is healthy)",
		"Start the node as usual, with the same -config and environment.",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("summary = %q, want it to contain %q", text, want)
		}
	}

	nothingKept := pageExampleRepair()
	nothingKept.LastGoodSeq = 0
	text = repairLogSummary(nothingKept)
	if want := "after sequence 0 (the log keeps no entry)"; !strings.Contains(text, want) {
		t.Errorf("summary with no good entry = %q, want it to contain %q", text, want)
	}
}

// TestBackupRestorePageQuotesTheRepairSummary pins the user page's summary
// example to the text repairLogSummary prints, so the page cannot drift from
// the command.
func TestBackupRestorePageQuotesTheRepairSummary(t *testing.T) {
	path, err := repofile.Find("docs/user/backup-restore.md")
	if err != nil {
		t.Fatalf("finding the backup-restore page: %v", err)
	}
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	summary := strings.TrimSpace(repairLogSummary(pageExampleRepair()))
	if !strings.Contains(string(page), summary) {
		t.Errorf("docs/user/backup-restore.md does not quote the repair summary as -repair-log prints it:\n%s", summary)
	}
}
