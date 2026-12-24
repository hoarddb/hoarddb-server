package storage

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestBackupRestorePageQuotesTheDamagedLogRefusal pins the user page to the
// refusal the server words today and to the facts an operator needs at 3am:
// torn tail versus damaged middle, how a power cut or kernel crash can land
// here (and what a buffered database changes), and restore from a replica or
// backup or run the repair command as the way out.
func TestBackupRestorePageQuotesTheDamagedLogRefusal(t *testing.T) {
	page := string(repofile.Read(t, "docs/user/backup-restore.md"))
	section := pageSectionUnder(t, page, "## When the log refuses a damaged entry")

	refusal := (&WALDamagedError{
		Segment:        "wal_00014.log",
		Path:           "/var/lib/hoarddb/ring/wal/wal_00014.log",
		Offset:         66925270,
		Reason:         "entry at offset 66925270 failed its checksum",
		LastGoodSeq:    9811201,
		LastGoodOffset: 66924001,
		Whole:          212,
		FirstWholeSeq:  9811203,
		LastWholeSeq:   9811414,
		DiscardBytes:   182723,
	}).Error()
	flatten := func(text string) string { return strings.Join(strings.Fields(text), " ") }
	if !strings.Contains(flatten(section), flatten(refusal)) {
		t.Errorf("docs/user/backup-restore.md does not quote the damaged-log refusal as the server words it:\n%s", refusal)
	}

	lower := strings.ToLower(section)
	for _, want := range []struct{ what, text string }{
		{"torn tail", "torn tail"},
		{"damaged middle", "damaged middle"},
		{"power cut", "power cut"},
		{"kernel crash", "kernel crash"},
		{"buffered database", "buffered"},
		{"restore from a replica or a backup today", "restore"},
		{"repair command named", "hoarddb-server -repair-log"},
	} {
		if !strings.Contains(lower, want.text) {
			t.Errorf("docs/user/backup-restore.md section %q does not say %s (missing %q)", "When the log refuses a damaged entry", want.what, want.text)
		}
	}
}

// pageSectionUnder returns the markdown from heading to the next level-2
// heading, failing the test when the heading is absent.
func pageSectionUnder(t *testing.T, page, heading string) string {
	t.Helper()
	start := strings.Index(page, heading+"\n")
	if start < 0 {
		t.Fatalf("docs/user/backup-restore.md has no heading %q", heading)
	}
	rest := page[start+len(heading):]
	if end := strings.Index(rest, "\n## "); end >= 0 {
		rest = rest[:end]
	}
	return rest
}
