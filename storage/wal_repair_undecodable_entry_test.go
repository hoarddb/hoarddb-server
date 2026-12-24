package storage

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// snapshotTree returns every regular file under root with its bytes, so a
// refused repair can be checked to have written, moved and created nothing.
func snapshotTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	walkErr := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		content, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		files[path] = content
		return nil
	})
	if walkErr != nil {
		t.Fatalf("snapshotting %s: %v", root, walkErr)
	}
	return files
}

// TestWALRepairNamesTheFixForADiscardedEntryThatPassedItsChecksumButCannotBeDecoded:
// -repair-log lists every whole frame after the damage before it cuts anything. A
// frame there that passed its checksum but does not open (sealed) or does not parse
// (plain) stopped the repair with a bare "decoding sealed frame at offset N:
// cipher: message authentication failed" or "parsing plain frame at offset N",
// naming no keystore, build or restore. The repair must still refuse and change
// nothing, and its refusal must give the same ways out as the reader and the open.
// Break: return the bare decoder error from repairFrameDecoder.frameAt.
func TestWALRepairNamesTheFixForADiscardedEntryThatPassedItsChecksumButCannotBeDecoded(t *testing.T) {
	for _, tc := range undecodableEntryCases() {
		t.Run(tc.name, func(t *testing.T) {
			ringDir := t.TempDir()
			dir := filepath.Join(ringDir, "wal")
			keys := tc.keys(t)
			raw := append([]byte(nil), writeLog(t, dir, keys, 5)...)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 5 {
				t.Fatalf("SCENARIO NOT REACHED: segment 1 holds %d entries, want 5", len(offsets))
			}
			// Entry 2: a flipped byte under a checksum left bad, the middle
			// damage the repair is asked to cut.
			bodyStart := 8
			if framesSealed(raw) {
				bodyStart = 8 + walSeqFieldLen + walNonceLen
			}
			raw[offsets[1]+bodyStart+2] ^= 0xff
			// Entry 4: altered under a repaired checksum, so the probe finds it
			// as a whole frame and only the decode fails.
			target := offsets[3]
			tc.damage(t, raw, target)
			if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
				t.Fatalf("writing segment 1: %v", err)
			}
			before := snapshotTree(t, ringDir)

			_, err := RepairWAL(dir, keys, RepairRequest{
				Segment: segmentFileName(1),
				Offset:  int64(offsets[1]),
			})
			requireUndecodableEntryAdvice(t, "RepairWAL", err, segmentFileName(1), target, dir, tc.wantFix)

			after := snapshotTree(t, ringDir)
			if len(after) != len(before) {
				t.Errorf("the refused repair left %d files under %s, want the %d it found", len(after), ringDir, len(before))
			}
			for path, content := range before {
				if !bytes.Equal(after[path], content) {
					t.Errorf("the refused repair changed %s (%d bytes before, %d after)", path, len(content), len(after[path]))
				}
			}
		})
	}
}
