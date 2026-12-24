package wire

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestNodeStartedDuringARepairNamesTheRepairAndThePageSaysSo pins what a node
// says when another process holds its log directory lock. Since the repair
// locks the log directory rather than the store, a node started while
// -repair-log runs opens its store and stops at the log: the refusal must name
// the repair as a holder and say to wait for it, and the user page must say the
// same, so an operator knows the refusal is expected while a repair runs.
func TestNodeStartedDuringARepairNamesTheRepairAndThePageSaysSo(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the log directory lock exists only on Linux")
	}
	ringDir := t.TempDir()
	logDir := filepath.Join(ringDir, "wal")
	if err := os.Mkdir(logDir, 0o700); err != nil {
		t.Fatalf("creating the log directory: %v", err)
	}
	release, held, err := storage.LockLogDirectory(logDir)
	if err != nil || held {
		t.Fatalf("LockLogDirectory = held %v, err %v; want the lock", held, err)
	}
	t.Cleanup(release)

	node, err := OpenNode(context.Background(), NodeConfig{Dir: ringDir, MemTableMB: 8})
	if err == nil {
		if closeErr := node.Close(); closeErr != nil {
			t.Errorf("closing the node that should not have opened: %v", closeErr)
		}
		t.Fatal("OpenNode opened a node whose log directory another process holds")
	}
	holders := "is locked by another hoardDB process: a running node, or a hoarddb-server -repair-log run on this data directory. " +
		"Stop that node, or wait for the repair to exit, then start this node again"
	for _, want := range []string{logDir, holders} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("OpenNode error = %q, want it to contain %q", err, want)
		}
	}

	path, err := repofile.Find("docs/user/backup-restore.md")
	if err != nil {
		t.Fatalf("finding the backup-restore page: %v", err)
	}
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	flat := strings.Join(strings.Fields(string(page)), " ")
	for _, want := range []string{
		holders,
		"opens its store and then refuses at its log",
	} {
		if !strings.Contains(flat, want) {
			t.Errorf("docs/user/backup-restore.md does not say %q", want)
		}
	}
	if strings.Contains(flat, "same store lock") {
		t.Error("docs/user/backup-restore.md still says the repair takes the store lock; it locks the log directory")
	}
}
