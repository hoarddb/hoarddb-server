package cli

import (
	"os"
	"path/filepath"
	"testing"
)

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s mode = %o, want %o", path, got, want)
	}
}

// TestSectionFileWriterCreatesPrivateFile covers the stores and dead section
// files, which only exist for some buckets.
func TestSectionFileWriterCreatesPrivateFile(t *testing.T) {
	previousMask := setUmaskForTest(0)
	t.Cleanup(func() { setUmaskForTest(previousMask) })

	sectionPath := filepath.Join(t.TempDir(), "users.stores.bson")
	section := sectionFileWriter{path: sectionPath, hasher: newTestHasher()}
	if err := section.write([]byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := section.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	assertMode(t, sectionPath, 0o600)
}
