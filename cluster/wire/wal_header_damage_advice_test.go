package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestDamagedLogAdviceNamesTheRepairForEveryNodeAndNoLogRestore: a damaged
// segment header refused at open, and damage the reader found, get the
// -repair-log command with the segment and offset on a single node and on a
// member, and neither text tells anyone to restore the log from a replica or a
// backup; a member is never told to put back a copy (BUG-1264, BUG-1265).
// Break by dropping the WALDamagedError case from ringRefusalWithAdvice, or by
// putting the restore advice back into the reader's text.
func TestDamagedLogAdviceNamesTheRepairForEveryNodeAndNoLogRestore(t *testing.T) {
	ringDir := "/var/lib/hoarddb/ring"
	refusals := map[string]*storage.WALDamagedError{
		"header at open": {
			Segment: "wal_00003.log", Path: ringDir + "/wal/wal_00003.log", Offset: 0, HeaderDamaged: true, LastGoodOffset: -1,
			Reason: "segment header is not one this log writes (flags 81 at offset 6 are not segment format 2 (01, or 03 when sealed))",
		},
		"reader": {
			Segment: "wal_00003.log", Path: ringDir + "/wal/wal_00003.log", Offset: 96, LastGoodSeq: 7, LastGoodOffset: 24,
			Reason: "entry at offset 96 failed its checksum", BelowNewest: true, LaterSegments: 2, FoundByReader: true,
		},
	}
	for name, damaged := range refusals {
		for _, member := range []bool{false, true} {
			text := ringRefusalWithAdvice(damaged, ringDir, member, false, 0).Error()
			command := "hoarddb-server -repair-log " + damaged.Segment + ":"
			if damaged.HeaderDamaged {
				command += "0"
			} else {
				command += "96"
			}
			if !strings.Contains(text, command) {
				t.Errorf("%s, member %v: %q lacks %q", name, member, text, command)
			}
			lower := strings.ToLower(text)
			for _, forbidden := range []string{"restore the log", "backup", "from a replica"} {
				if strings.Contains(lower, forbidden) {
					t.Errorf("%s, member %v: %q advises %q", name, member, text, forbidden)
				}
			}
			if member && strings.Contains(text, "put back a copy") {
				t.Errorf("%s: a member is told to put back a copy: %q", name, text)
			}
		}
	}
}
