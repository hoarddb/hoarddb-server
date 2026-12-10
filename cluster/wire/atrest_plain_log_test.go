package wire

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestAKeylessRingLogIsWrittenUnsealed: a ring node opened with no at-rest keys writes every log
// segment with a plaintext header and its records readable as written. The sealed run beside it
// (TestASealedPreallocatedRingLogReadsBackThroughTheCursor) proves keys seal the log; without this
// one, a build that sealed a keyless node's log under some default key, or wrote a sealed header
// it could not read back after a key was added, would pass every test. Found missing by the
// legacy deletion's slice 2+4 verifier: only the old mode's WAL had this check.
func TestAKeylessRingLogIsWrittenUnsealed(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ring")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, NodeConfig{Dir: dir})
	if err != nil {
		t.Fatalf("OpenNode: %v", err)
	}
	u30iSchema(t, node)
	const marker = "Plaintext-Ada"
	for i := range atRestLogDocs {
		if _, err := node.Insert(ctx, u30iDB, "User", u30iUser(fmt.Sprintf("u%03d", i), marker, int32(i))); err != nil {
			t.Fatalf("inserting u%03d: %v", i, err)
		}
	}
	running := readWholeLogThroughTheCursor(t, node)
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}

	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("no log segment under %s (%v)", filepath.Join(dir, "wal"), err)
	}
	seen := false
	for _, segment := range segments {
		contents, err := os.ReadFile(segment)
		if err != nil {
			t.Fatalf("reading %s: %v", segment, err)
		}
		if len(contents) < 24 {
			t.Fatalf("%s holds %d bytes, too few for a segment header", segment, len(contents))
		}
		if storage.IsSealedWALSegmentHeader(contents[:24]) {
			t.Fatalf("%s has a sealed header, but the node was opened with no at-rest keys", segment)
		}
		if bytes.Contains(contents, []byte(marker)) {
			seen = true
		}
	}
	if !seen {
		t.Fatalf("no log segment holds the inserted name %q as written: the keyless log is not plaintext", marker)
	}

	reopened, err := OpenNode(ctx, NodeConfig{Dir: dir})
	if err != nil {
		t.Fatalf("reopening the keyless node: %v", err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("closing the reopened node: %v", err)
		}
	})
	if again := readWholeLogThroughTheCursor(t, reopened); again != running {
		t.Fatalf("the reopened log reads %d entries through the cursor, the running one read %d", again, running)
	}
}
