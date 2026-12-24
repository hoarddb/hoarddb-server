package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// checkedScanKeys is a key source for a log written by a test.
type checkedScanKeys struct{}

func (checkedScanKeys) CurrentEpoch() uint64                { return 1 }
func (checkedScanKeys) FileKey(uint64, int) ([]byte, error) { return make([]byte, 32), nil }

// TestTheSealedMaterialCheckReadsBothHeaderFormats: the check that stops a
// start with a lost key file, and the one that names plaintext segments, judge
// a segment by its first bytes. Both know a segment whose header has a
// checksum and one held in format 2, sealed and plain, and a segment that is
// nothing but its header. Break by reading 24 bytes of the 32-byte header: the
// check then finds no sealed segment and the start mints a new key beside
// sealed data.
func TestTheSealedMaterialCheckReadsBothHeaderFormats(t *testing.T) {
	for _, hold := range []bool{false, true} {
		for _, sealedLog := range []bool{false, true} {
			var keys storage.WALKeySource
			if sealedLog {
				keys = checkedScanKeys{}
			}
			dir := t.TempDir()
			w, err := storage.OpenWALWithOptions(dir, keys, storage.WALOptions{HoldFormat2: hold})
			if err != nil {
				t.Fatalf("OpenWALWithOptions: %v", err)
			}
			for _, headerOnly := range []bool{true, false} {
				if !headerOnly {
					if _, err := w.Append("b", storage.OpInsert, []byte("k"), []byte("v")); err != nil {
						t.Fatalf("Append: %v", err)
					}
				}
				info, err := os.Stat(filepath.Join(dir, "wal_00001.log"))
				if err != nil {
					t.Fatal(err)
				}
				if headerOnly && (info.Size() == 24) != hold {
					t.Fatalf("SCENARIO NOT REACHED: held=%v and the empty segment is %d bytes", hold, info.Size())
				}
				sealedNames, err := findSealedWALSegments(dir, "ring/wal")
				if err != nil {
					t.Fatal(err)
				}
				plainNames, err := findPlainWALSegments(dir, "ring/wal")
				if err != nil {
					t.Fatal(err)
				}
				if (len(sealedNames) == 1) != sealedLog || (len(plainNames) == 1) == sealedLog {
					t.Errorf("held=%v, sealed=%v, header only=%v: found sealed %v and plain %v", hold, sealedLog, headerOnly, sealedNames, plainNames)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	}
}
