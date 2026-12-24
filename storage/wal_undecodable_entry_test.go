package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// undecodableEntryCase is an entry that passed its checksum and still cannot be
// used: a sealed entry whose AEAD open fails, or a plain entry whose body does
// not parse. Neither is a torn or bit-flipped write, since the checksum held,
// so the cause is a wrong key, an altered entry or a build this one cannot
// read, and a -repair-log command would discard entries the right key or build
// can read.
type undecodableEntryCase struct {
	name    string
	keys    func(t *testing.T) WALKeySource
	damage  func(t *testing.T, raw []byte, offset int)
	wantFix string
}

func undecodableEntryCases() []undecodableEntryCase {
	return []undecodableEntryCase{
		{
			name: "sealed entry fails to decrypt",
			keys: func(t *testing.T) WALKeySource { return newSealedTestKeySource(t) },
			damage: func(t *testing.T, raw []byte, offset int) {
				t.Helper()
				raw[offset+8+walSeqFieldLen+walNonceLen+1] ^= 0xff
				repairSealedCRC(t, raw, int64(offset))
			},
			wantFix: "start the node with the encryption keystore that wrote the segment",
		},
		{
			name: "plain entry passes its checksum and does not parse",
			keys: func(t *testing.T) WALKeySource { return nil },
			damage: func(t *testing.T, raw []byte, offset int) {
				t.Helper()
				format, err := parseWALv3Header(raw[:WALSegmentHeaderLen])
				if err != nil {
					t.Fatalf("SCENARIO NOT REACHED: the plain segment has no format 2 header: %v", err)
				}
				bodyLen := int(uint32(binary.BigEndian.Uint64(raw[offset:])))
				body := raw[offset+8 : offset+8+bodyLen]
				// The bucket length word after the sequence and the op byte:
				// claiming more bytes than the body holds fails the parse.
				binary.BigEndian.PutUint32(body[9:13], 0x00ffffff)
				binary.BigEndian.PutUint64(raw[offset:], uint64(uint32(bodyLen))|uint64(format.checksum(nil, body))<<32)
			},
			wantFix: "start the node with the hoarddb-server build that wrote the log",
		},
	}
}

// requireUndecodableEntryAdvice checks that err names the segment and offset,
// gives both ways out (the key or build that wrote the log, and a rebuild of the
// node that keeps this log), and offers no repair command and no older log.
func requireUndecodableEntryAdvice(t *testing.T, where string, err error, segment string, offset int, dir, wantFix string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s returned no error over an entry that cannot be decoded", where)
	}
	var damaged *WALDamagedError
	if errors.As(err, &damaged) {
		t.Errorf("%s error is a *WALDamagedError, whose -repair-log command discards entries the right key or build can read: %v", where, err)
	}
	text := err.Error()
	for _, part := range []string{
		segment,
		fmt.Sprintf("offset %d", offset),
		wantFix,
	} {
		if !strings.Contains(text, part) {
			t.Errorf("%s error %q does not contain %q", where, text, part)
		}
	}
	requireRebuildWithoutAnOlderLog(t, where, text, dir)
	if strings.Contains(text, "-repair-log") {
		t.Errorf("%s error %q offers -repair-log for an entry that passed its checksum", where, text)
	}
}

// requireRebuildWithoutAnOlderLog checks the way out of a log this node cannot
// read: keep the ring directory, rebuild from the other members or from a dump,
// and never put back an older log, which gives acknowledged sequences again
// (BUG-1265).
func requireRebuildWithoutAnOlderLog(t *testing.T, where, text, dir string) {
	t.Helper()
	for _, part := range []string{
		fmt.Sprintf("keep %s as it is", filepath.Dir(dir)),
		"do not put back an older copy of the log",
		"'replace-node <node> --with <node>@<addr>'",
		"'hoarddb restore <dump file>'",
	} {
		if !strings.Contains(text, part) {
			t.Errorf("%s error %q does not contain %q", where, text, part)
		}
	}
	for _, forbidden := range []string{"restore the log", "backup", "replica"} {
		if strings.Contains(strings.ToLower(text), forbidden) {
			t.Errorf("%s error %q advises %q", where, text, forbidden)
		}
	}
}

// TestWALReaderNamesTheFixForAnEntryThatPassedItsChecksumButCannotBeDecoded:
// the reader over a lower segment, through ReadFrom and through
// OpenCursor/ReadBatch, used to return a bare "could not be decrypted" or
// "cannot be read" with no way out. It must name the key or build that wrote
// the log and the rebuild, and still offer no repair command. Break: return
// the bare error, or route it through damage().
func TestWALReaderNamesTheFixForAnEntryThatPassedItsChecksumButCannotBeDecoded(t *testing.T) {
	for _, tc := range undecodableEntryCases() {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			keys := tc.keys(t)
			segments := writeSegmentedLog(t, dir, keys, 2)
			raw := append([]byte(nil), segments[0]...)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) < 3 {
				t.Fatalf("SCENARIO NOT REACHED: segment 1 holds %d entries, want at least 3", len(offsets))
			}
			target := offsets[1]
			tc.damage(t, raw, target)
			if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
				t.Fatalf("writing segment 1: %v", err)
			}
			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL: %v (the open must stop at the newest segment and leave segment 1 to the reader)", err)
			}
			defer closeWAL(t, w)

			_, readErr := w.ReadFrom(1)
			requireUndecodableEntryAdvice(t, "ReadFrom", readErr, segmentFileName(1), target, dir, tc.wantFix)

			cursor, err := w.OpenCursor(1)
			if err != nil {
				t.Fatalf("OpenCursor(1): %v", err)
			}
			_, _, batchErr := w.ReadBatch(cursor, ^uint64(0), 1<<30)
			requireUndecodableEntryAdvice(t, "ReadBatch", batchErr, segmentFileName(1), target, dir, tc.wantFix)
		})
	}
}

// TestWALOpenNamesTheFixForAnEntryThatPassedItsChecksumButCannotBeDecoded
// (the open's side): the open's scan of the newest segment refuses the same
// entries, and must give the same ways out as the reader. Break: drop the fix
// from the open's text.
func TestWALOpenNamesTheFixForAnEntryThatPassedItsChecksumButCannotBeDecoded(t *testing.T) {
	for _, tc := range undecodableEntryCases() {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			keys := tc.keys(t)
			raw := append([]byte(nil), writeLog(t, dir, keys, 3)...)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 3 {
				t.Fatalf("SCENARIO NOT REACHED: segment 1 holds %d entries, want 3", len(offsets))
			}
			target := offsets[1]
			tc.damage(t, raw, target)
			if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
				t.Fatalf("writing segment 1: %v", err)
			}
			w, err := OpenWAL(dir, keys)
			if err == nil {
				closeWAL(t, w)
			}
			requireUndecodableEntryAdvice(t, "OpenWAL", err, segmentFileName(1), target, dir, tc.wantFix)
		})
	}
}

// TestWALReadFromASealedLogWithoutItsKeyAdvisesNoOlderLog: ReadFrom over a
// sealed segment with no key names the keystore, and the rebuild for a node that
// lost it. Break: send the operator to a copy of the log.
func TestWALReadFromASealedLogWithoutItsKeyAdvisesNoOlderLog(t *testing.T) {
	_, dir := newRepairRingDir(t)
	keys := newSealedTestKeySource(t)
	writeLog(t, dir, keys, 3)
	w := openWALOrFail(t, dir, keys)
	defer closeWAL(t, w)
	w.keys = nil
	_, err := w.ReadFrom(1)
	if err == nil {
		t.Fatal("ReadFrom returned no error over a sealed segment it has no key for")
	}
	if want := "start the node with the encryption keystore that wrote"; !strings.Contains(err.Error(), want) {
		t.Errorf("ReadFrom error %q does not contain %q", err, want)
	}
	requireRebuildWithoutAnOlderLog(t, "ReadFrom", err.Error(), dir)
}
