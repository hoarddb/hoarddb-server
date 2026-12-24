package wire

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// logSegmentFlags is byte 6, the format flags, of every log segment of the ring directory dir, in
// segment order, or 0 for a segment without a header.
func logSegmentFlags(t *testing.T, dir string) []byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no log segment under %s (%v)", dir, err)
	}
	sort.Strings(paths)
	var flags []byte
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !storage.IsPlainWALSegmentHeader(raw) && !storage.IsSealedWALSegmentHeader(raw) {
			t.Fatalf("%s has no whole segment header", path)
		}
		flags = append(flags, raw[6])
	}
	return flags
}

// TestTheLogHeadersGetTheirChecksumAfterTheFinalize: a member of a cluster at version 7 writes only
// log segments release 1.3 reads, across a restart too, so it can go back to 1.3. The first write
// after the finalize to 8 goes to a segment with a checksummed header, without a restart, and the
// node reads every document before and after one. Against: the hold not passed to the log, which
// breaks the way back, and the hold not released, which leaves the old header until a restart.
func TestTheLogHeadersGetTheirChecksumAfterTheFinalize(t *testing.T) {
	const format2, format3 = 0x01, 0x04
	dir := ru1Written(t)
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), nil)
	ru1ReadsBack(t, node)
	if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser("held", "Held", 40)); err != nil {
		t.Fatal(err)
	}
	for i, flags := range logSegmentFlags(t, dir) {
		if flags&format3 != 0 || flags&format2 == 0 {
			t.Fatalf("segment %d of a member at version 7 has flags %#02x, which release 1.3 refuses", i+1, flags)
		}
	}
	ru1Finalize(t, node, 7, 8)
	if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser("checked", "Checked", 41)); err != nil {
		t.Fatal(err)
	}
	after := logSegmentFlags(t, dir)
	if newest := after[len(after)-1]; newest&format3 == 0 {
		t.Fatalf("after the finalize and a write the newest segment has flags %#02x, want a checksummed header (all: %x)", newest, after)
	}
	ru1ReadsBack(t, node)
	ru1Close(t, node)

	node = ru1MustOpen(t, dir, nil, nil)
	defer ru1Close(t, node)
	ru1ReadsBack(t, node)
	for id, name := range map[string]string{"held": "Held", "checked": "Checked"} {
		doc, err := node.Get(context.Background(), u30iDB, "User", id)
		if err != nil {
			t.Fatalf("Get %s after the restart: %v", id, err)
		}
		if got := u30iString(t, doc, "Name"); got != name {
			t.Fatalf("Get %s after the restart: Name %q, want %q", id, got, name)
		}
	}
}

// TestTheLogHoldFollowsTheFormatMarker: the hold ends with the marker, not with the version: every
// format below the one of the feature's level keeps it. Against: a literal format number that a
// later level leaves behind.
func TestTheLogHoldFollowsTheFormatMarker(t *testing.T) {
	brought := ringFormatOfLevel[cluster.FeatureCheckedLogHeader.Level]
	if brought == 0 {
		t.Fatalf("no ring format for level %d", cluster.FeatureCheckedLogHeader.Level)
	}
	for at, want := range map[int]bool{brought - 1: true, brought: false, brought + 1: false} {
		if got := (&formatState{at: at}).holdsLogFormat2(); got != want {
			t.Errorf("a directory at format %d holds format 2: %v, want %v", at, got, want)
		}
	}
}
