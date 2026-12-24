package wire

import (
	"os"
	"path/filepath"
	"testing"
)

// TestAFailedRemovalImageDoesNotEndTheTestInsideTheRemoval: the images of a power cut inside a removal are
// taken from the log's removal call, which runs under the log's lock on the test's own goroutine. An image
// that cannot be taken (a full temp filesystem in the release run of 2026-12-23) must not fail the test from
// there: t.Fatal ends the goroutine with the lock held, the cleanup's Node.Close then waits on that lock,
// and the run reports a 30-minute hang in place of the reason. The removal must return, and the reason must
// be kept for the round to report.
func TestAFailedRemovalImageDoesNotEndTheTestInsideTheRemoval(t *testing.T) {
	dir := t.TempDir()
	segment := filepath.Join(dir, "wal", "wal_000001.log")
	if err := os.MkdirAll(filepath.Dir(segment), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(segment, []byte("a segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The directory holds no store, so the image's copy of it fails.
	images := &cutRemovalImages{run: &cutInvariantRun{t: t, dir: dir, imagesDir: t.TempDir()}, capturing: true}
	removed := false
	err := images.wrap("remove", segment, func() error {
		removed = true
		return os.Remove(segment)
	})
	if err != nil || !removed {
		t.Fatalf("the removal itself worked, and the wrap returned %v (removal called: %v)", err, removed)
	}
	if images.failure == nil {
		t.Fatal("an image that could not be taken left no failure for the round to report")
	}
	if len(images.images) != 0 {
		t.Fatalf("a failed image was kept for the round to open: %v", images.images)
	}
}
