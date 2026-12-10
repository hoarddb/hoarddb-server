package wire

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// Tests of reading the previous ring format: which ring formats a node opens, what it writes into
// a fresh directory, and when FORMAT rises.

// ru1Range is a declared range {lo, hi, writes}.
func ru1Range(lo, hi, writes uint8) *cluster.StateRange {
	return &cluster.StateRange{Min: lo, Max: hi, Writes: writes}
}

// ru1Rows is the build's table with the rows of the levels above it a stand-in declares.
func ru1Rows(extra map[uint8]int) map[uint8]int {
	rows := map[uint8]int{}
	for level, format := range ringFormatOfLevel {
		rows[level] = format
	}
	for level, format := range extra {
		rows[level] = format
	}
	return rows
}

// TestReadableRingFormatsCoverEveryLevelInTheRange, the table half: a node reads the
// format of every level it declares, interior levels included, and nothing outside; one level is
// one format; a declared level with no row is an error naming the level; a zero range (a test
// node that declares nothing) reads the build's own format.
func TestReadableRingFormatsCoverEveryLevelInTheRange(t *testing.T) {
	two := ru1Rows(map[uint8]int{8: 16, 9: 17})
	for name, c := range map[string]struct {
		levels cluster.StateRange
		rows   map[uint8]int
		want   []int
	}{
		"the build's own range":        {*ru1Range(7, 7, 7), ringFormatOfLevel, []int{15}},
		"two levels above Min":         {*ru1Range(7, 9, 7), two, []int{15, 16, 17}},
		"a range below the build":      {*ru1Range(1, 2, 1), ringFormatOfLevel, []int{9, 10}},
		"a zero range":                 {cluster.StateRange{}, ringFormatOfLevel, []int{ringFormat}},
		"the persona with its one row": {*ru1Range(7, 8, 7), ru1Rows(map[uint8]int{8: 16}), []int{15, 16}},
	} {
		got, err := readableRingFormats(c.levels, c.rows)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: readable formats %v (%v), want %v", name, got, err, c.want)
		}
	}
	// Level 9 is the first with no row: level 8 has one with the removal rules.
	if _, err := readableRingFormats(*ru1Range(7, 9, 7), ringFormatOfLevel); err == nil || !strings.Contains(err.Error(), "level 9") {
		t.Errorf("a declared level with no row gave %v, want an error naming level 9", err)
	}
}

// TestADeclaredLevelWithNoRingFormatIsRefusedAtOpen: a node that declares a level the
// build's table has no format for, and no override names, is refused by OpenNode naming the level,
// before anything is written; with the override it opens.
func TestADeclaredLevelWithNoRingFormatIsRefusedAtOpen(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, NodeConfig{Dir: dir, Cluster: &ClusterOptions{StateRange: ru1Range(7, 9, 7), InsecureTestOnly: true}})
	if err == nil {
		_ = node.Close()
		t.Fatal("a node declaring level 9 with no ring format for it opened")
	}
	if !strings.Contains(err.Error(), "level 9") {
		t.Fatalf("the refusal %q does not name level 9", err)
	}
	if digest := treeDigest(t, dir); len(digest) != 1 {
		t.Fatalf("the refused open wrote into the directory: %v", digest)
	}
}

// TestTheBuildsLevelHasTheBuildsRingFormat: the production table and the constant agree.
func TestTheBuildsLevelHasTheBuildsRingFormat(t *testing.T) {
	if got, ok := RingFormatOfLevel(cluster.StateLevel); !ok || got != ringFormat {
		t.Fatalf("level %d maps to ring format %d (%v), want %d", cluster.StateLevel, got, ok, ringFormat)
	}
}

// ru1Open opens a one-voter cluster node on dir that declares levels (nil: the build's range)
// with rows added to the build's ring format table.
func ru1Open(t *testing.T, dir string, levels *cluster.StateRange, rows map[uint8]int) (*Node, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir, NodeID: "n1", Cluster: &ClusterOptions{
		Listener: listener, InsecureTestOnly: true, RaftLogger: hclog.NewNullLogger(), StateRange: levels, RingFormats: rows}}))
	if err != nil {
		_ = listener.Close()
	}
	return node, err
}

func ru1MustOpen(t *testing.T, dir string, levels *cluster.StateRange, rows map[uint8]int) *Node {
	t.Helper()
	node, err := ru1Open(t, dir, levels, rows)
	if err != nil {
		t.Fatalf("OpenNode(%s) declaring %+v: %v", dir, levels, err)
	}
	// A reopened one-voter node serves once it leads and has applied its log.
	deadline := time.Now().Add(30 * time.Second)
	for !node.raft.IsLeader() || !node.raft.LogApplied() {
		if time.Now().After(deadline) {
			ru1Close(t, node)
			t.Fatalf("the node on %s never led with its log applied", dir)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return node
}

func ru1Close(t *testing.T, node *Node) {
	t.Helper()
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
}

// ru1Written is a directory the previous release wrote as a one-voter cluster node: a stand-in for
// the build at level 7, so format 15, cluster version 7, schema and the acknowledged documents of
// ru1Users. Closed. The personas of these tests are the releases around level 7; the build itself
// is a level above it, whose own open of this directory is the "plain" open.
func ru1Written(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ring")
	node := ru1MustOpen(t, dir, ru1Range(7, 7, 7), nil)
	u30iSchema(t, node)
	for _, id := range ru1Users {
		if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser(id, "name-"+id, 30)); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	ru1Close(t, node)
	return dir
}

var ru1Users = []string{"u1", "u2", "u3"}

// ru1ReadsBack fails unless node serves every acknowledged document of ru1Written.
func ru1ReadsBack(t *testing.T, node *Node) {
	t.Helper()
	for _, id := range ru1Users {
		// A reopened node answers "retry" until its committed state and log tail are back.
		var doc Document
		var err error
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if doc, err = node.Get(context.Background(), u30iDB, "User", id); err == nil || time.Now().After(deadline) {
				break
			}
		}
		if err != nil {
			t.Fatalf("Get %s: %v", id, err)
		}
		if got := u30iString(t, doc, "Name"); got != "name-"+id {
			t.Fatalf("Get %s: Name %q", id, got)
		}
	}
}

func ru1File(t *testing.T, path string) (string, time.Time) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw), info.ModTime()
}

func ru1SetFormat(t *testing.T, dir string, format int) {
	t.Helper()
	mustWrite(t, filepath.Join(dir, ringFormatFile), ringFormatPrefix+strconv.Itoa(format)+"\n")
}

// TestANewerBuildOpensThePreviousFormatAndLeavesBothMarkers, the restart leg of a mixed format: a
// directory this build wrote (format 15, version 7, acknowledged writes) is reopened by a stand-in
// for the next release ({7, 8, 7}, f(8) = 16). It opens, serves the writes, and leaves FORMAT and
// CLUSTER_VERSION byte for byte with their modification times; the plain build then opens it
// again. Against: a reader of its own format only (15 refused by a build whose format is 16), and
// an open that rewrites a marker it could read.
func TestANewerBuildOpensThePreviousFormatAndLeavesBothMarkers(t *testing.T) {
	dir := ru1Written(t)
	stamp := time.Date(2021, 2, 3, 4, 5, 6, 0, time.UTC)
	markers := []string{filepath.Join(dir, ringFormatFile), filepath.Join(dir, "CLUSTER_VERSION")}
	before := map[string]string{}
	for _, marker := range markers {
		if err := os.Chtimes(marker, stamp, stamp); err != nil {
			t.Fatal(err)
		}
		before[marker], _ = ru1File(t, marker)
	}
	if before[markers[0]] != ringFormatLineOf(15) || before[markers[1]] != "hoarddb cluster version 7\n" {
		t.Fatalf("the plain build left markers %q", before)
	}
	newer := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	ru1ReadsBack(t, newer)
	ru1Close(t, newer)
	for _, marker := range markers {
		content, modified := ru1File(t, marker)
		if content != before[marker] || !modified.Equal(stamp) {
			t.Errorf("%s is %q modified %v after the newer build's open, want %q at %v", marker, content, modified, before[marker], stamp)
		}
	}
	plain := ru1MustOpen(t, dir, nil, nil)
	ru1ReadsBack(t, plain)
	ru1Close(t, plain)
}

// TestAFreshDirectoryIsMarkedWithTheFormatOfMin: a fresh directory is marked with the
// format of the range's lowest level, what a node with no state writes, before the store opens: a
// stand-in {6, 7, 6} marks it 14, not 15, and {7, 8, 7} marks it 15, not 16 and not this build's
// constant. Against: the build's own format, or f(Max).
func TestAFreshDirectoryIsMarkedWithTheFormatOfMin(t *testing.T) {
	for _, c := range []struct {
		levels *cluster.StateRange
		rows   map[uint8]int
		want   int
	}{
		{ru1Range(7, 8, 7), map[uint8]int{8: 16}, 15},
		{ru1Range(8, 9, 8), map[uint8]int{8: 16, 9: 17}, 16},
	} {
		dir := filepath.Join(t.TempDir(), "ring")
		var seen string
		beforeStoreOpen = func(string) { seen, _ = ru1File(t, filepath.Join(dir, ringFormatFile)) }
		node, err := ru1Open(t, dir, c.levels, c.rows)
		beforeStoreOpen = nil
		if err == nil {
			ru1Close(t, node)
		}
		if want := ringFormatPrefix + strconv.Itoa(c.want) + "\n"; seen != want {
			t.Errorf("%+v: FORMAT holds %q when the store opens, want %q (open: %v)", *c.levels, seen, want, err)
		}
	}
}

// TestEveryFormatOfALevelInTheRangeIsReadable: a node declaring {6, 8, 6} with rows
// 7: 15 and 8: 16 opens a directory marked 14, 15 or 16 and leaves the marker; 13 is refused with the
// old text (below the first rolling format), 17 as newer than this build, and a number in a gap of
// the table as unknown. The text names the range it reads; for a range of one it is today's.
func TestEveryFormatOfALevelInTheRangeIsReadable(t *testing.T) {
	levels, rows := ru1Range(7, 9, 7), map[uint8]int{8: 16, 9: 17}
	written := ru1Written(t)
	for _, format := range []int{15, 16, 17} {
		ru1SetFormat(t, written, format)
		node := ru1MustOpen(t, written, levels, rows)
		ru1ReadsBack(t, node)
		ru1Close(t, node)
		if got, _ := ru1File(t, filepath.Join(written, ringFormatFile)); got != ringFormatPrefix+strconv.Itoa(format)+"\n" {
			t.Errorf("format %d: the open left FORMAT saying %q", format, got)
		}
	}
	refused := func(format int, levels *cluster.StateRange, rows map[uint8]int) *RingFormatRefusal {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "ring")
		mustMkdir(t, dir)
		ru1SetFormat(t, dir, format)
		before := treeDigest(t, dir)
		node, err := ru1Open(t, dir, levels, rows)
		if err == nil {
			ru1Close(t, node)
			t.Fatalf("format %d opened for %+v", format, *levels)
		}
		if after := treeDigest(t, dir); !reflect.DeepEqual(before, after) {
			t.Errorf("format %d: the refused open changed the directory", format)
		}
		var refusal *RingFormatRefusal
		if !errors.As(err, &refusal) {
			t.Fatalf("format %d: %v, want a *RingFormatRefusal", format, err)
		}
		return refusal
	}
	if r := refused(18, levels, rows); !r.newerThanThisBuild() || !strings.Contains(r.Error(), "which are formats 15 to 17") {
		t.Errorf("format 18: newer %v, text %q; want newer and the range named", r.newerThanThisBuild(), r.Error())
	}
	if r := refused(13, levels, rows); r.newerThanThisBuild() || !strings.Contains(r.Error(), "FORMAT says: hoarddb ring format 13") {
		t.Errorf("format 13: newer %v, text %q; want the old text", r.newerThanThisBuild(), r.Error())
	}
	if r := refused(17, levels, map[uint8]int{8: 16, 9: 18}); r.newerThanThisBuild() {
		t.Errorf("format 17 in a gap of the table is called newer: %q", r.Error())
	}
	// A range of one: today's text, byte for byte.
	dir := filepath.Join(t.TempDir(), "ring")
	mustMkdir(t, dir)
	ru1SetFormat(t, dir, ringFormat+1)
	if r := openExpectingRefusal(t, dir); r.Error() != wantRingFormatRefusal(dir, "FORMAT says: hoarddb ring format "+strconv.Itoa(ringFormat+1)) {
		t.Errorf("a build of one format says %q", r.Error())
	}
}

// TestALaggingMembersBehindFormatKeepsItsDirectoryAndNamesTheRelease, the refusal half of the
// behind-format case: a directory at format 15 opened by a build that reads 16 and 17 ({8, 9, 8})
// may be a member that was down through a finalize, which the cluster's entries would bring up,
// so it is refused with the behind-format text: keep the directory and start the release that
// wrote it once. Never the empty-directory or replace-node advice, which abandons RF 1 data, and
// nothing in the directory changes. A format 9 directory keeps today's text. The catch-up half is
// in the harness.
func TestALaggingMembersBehindFormatKeepsItsDirectoryAndNamesTheRelease(t *testing.T) {
	levels, rows := ru1Range(8, 9, 8), map[uint8]int{8: 16, 9: 17}
	dir := ru1Written(t)
	before := treeDigest(t, dir)
	node, err := ru1Open(t, dir, levels, rows)
	if err == nil {
		ru1Close(t, node)
		t.Fatal("a build that reads formats 16 and 17 opened a format 15 directory")
	}
	var behind *RingFormatBehindRefusal
	if !errors.As(err, &behind) {
		t.Fatalf("the refusal is %v, want a *RingFormatBehindRefusal", err)
	}
	release := "the release that wrote it"
	if named := cluster.ReleaseOf(levels.Min); named != "" {
		release = "release " + named
	}
	text := err.Error()
	for _, want := range []string{dir, "format 15", "formats 16 to 17", "Keep this directory", "start " + release} {
		if !strings.Contains(text, want) {
			t.Errorf("the behind-format text lacks %q: %s", want, text)
		}
	}
	for _, banned := range []string{"empty ring directory", "replace-node", "aside"} {
		if strings.Contains(text, banned) {
			t.Errorf("the behind-format text says %q: %s", banned, text)
		}
	}
	if after := treeDigest(t, dir); !reflect.DeepEqual(before, after) {
		t.Errorf("the refused open changed the directory:\n before %v\n after  %v", before, after)
	}

	old := filepath.Join(t.TempDir(), "ring")
	mustMkdir(t, old)
	ru1SetFormat(t, old, 9)
	_, err = ru1Open(t, old, levels, rows)
	var refusal *RingFormatRefusal
	if errors.As(err, &behind) || !errors.As(err, &refusal) || !strings.Contains(err.Error(), "FORMAT says: hoarddb ring format 9") {
		t.Errorf("a format 9 directory got %v, want today's format refusal", err)
	}
}

// ru1Facts is every entry under dir with its mode, size, modification time and content hash, as
// cmd/server/finalized_dir_test.go compares a refused start.
func ru1Facts(t *testing.T, dir string) map[string]string {
	t.Helper()
	facts := map[string]string{}
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		row := fmt.Sprintf("%v %d %v", info.Mode(), info.Size(), info.ModTime().UnixNano())
		if info.Mode().IsRegular() {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			row += fmt.Sprintf(" %x", sha256.Sum256(raw))
		}
		facts[path] = row
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return facts
}

// ru1Finalize commits SET_CLUSTER_VERSION from to on node, as the tests of cluster commit kind
// 0x10 (no finalize statement exists yet).
func ru1Finalize(t *testing.T, node *Node, from, to uint8) {
	t.Helper()
	st := node.raft.State()
	if _, err := node.raft.Propose(cluster.Command{Version: cluster.CommandVersion, Kind: cluster.CommandSetClusterVersion,
		BaseSeq: uint64(st.StateSeq), Body: cluster.SetClusterVersionBody(from, to, st.Members)}); err != nil {
		t.Fatalf("finalize %d to %d: %v", from, to, err)
	}
	if got := node.raft.State().ClusterVersion; got != to {
		t.Fatalf("the state is at version %d after the finalize to %d", got, to)
	}
}

// ru1Markers is what CLUSTER_VERSION and FORMAT hold.
func ru1Markers(dir string) (string, string) {
	version, _ := os.ReadFile(filepath.Join(dir, "CLUSTER_VERSION"))
	format, _ := os.ReadFile(filepath.Join(dir, ringFormatFile))
	return strings.TrimSpace(string(version)), strings.TrimSpace(string(format))
}

// ru1FormatWrites replaces the raise's FORMAT writer with write until the test ends. Set before the
// node opens: the FSM goroutine reads it.
func ru1FormatWrites(t *testing.T, write func(path string, content []byte) error) {
	t.Helper()
	writeFormatFile = write
	t.Cleanup(func() { writeFormatFile = storage.WriteFileDurably })
}

const (
	ru1VersionNow, ru1VersionNext = "hoarddb cluster version 7", "hoarddb cluster version 8"
	ru1FormatNow, ru1FormatNext   = "hoarddb ring format 15", "hoarddb ring format 16"
)

// TestTheFormatRisesAfterTheClusterVersionWhenAFinalizeApplies: a one-voter stand-in {6, 7, 6} at
// version 6 applies a finalize to 7. Between the two marker writes
// CLUSTER_VERSION says 7, FORMAT 14 and the published version is 6; just before FORMAT is written
// CLUSTER_VERSION says 7 and the version is still 6; afterwards the markers say 7 and 15 and the
// version 7 is published. Against: FORMAT never raised, or the version published first.
func TestTheFormatRisesAfterTheClusterVersionWhenAFinalizeApplies(t *testing.T) {
	// Bootstrapped by the plain build, at 6: a fresh stand-in would bootstrap at its Max.
	dir := ru1Written(t)
	var mu sync.Mutex
	var opened atomic.Pointer[Node]
	var between, beforeFormat []string
	// observe runs on the FSM goroutine, possibly while the node is still opening: the node comes
	// through opened, never through mu, which the hooks take and the open must not hold.
	observe := func() []string {
		version, format := ru1Markers(dir)
		published := "no node yet"
		if node := opened.Load(); node != nil {
			published = strconv.Itoa(int(node.raft.ClusterVersion()))
		}
		return []string{version, format, published}
	}
	restore := cluster.SetClusterVersionMarkerHooksForTest(nil, func(version uint8) {
		if version == 8 {
			mu.Lock()
			between = observe()
			mu.Unlock()
		}
	})
	t.Cleanup(restore)
	ru1FormatWrites(t, func(path string, content []byte) error {
		mu.Lock()
		beforeFormat = observe()
		mu.Unlock()
		return storage.WriteFileDurably(path, content)
	})
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	opened.Store(node)
	defer ru1Close(t, node)
	ru1Finalize(t, node, 7, 8)
	mu.Lock()
	defer mu.Unlock()
	if want := []string{ru1VersionNext, ru1FormatNow, "7"}; !reflect.DeepEqual(between, want) {
		t.Errorf("between the marker writes: %q, want %q", between, want)
	}
	if want := []string{ru1VersionNext, ru1FormatNow, "7"}; !reflect.DeepEqual(beforeFormat, want) {
		t.Errorf("just before FORMAT is written: %q, want %q", beforeFormat, want)
	}
	if version, format := ru1Markers(dir); version != ru1VersionNext || format != ru1FormatNext || node.raft.ClusterVersion() != 8 {
		t.Errorf("after the finalize: %q, %q, published %d; want 7, 15, 7", version, format, node.raft.ClusterVersion())
	}
}

// ru1StateB is a directory in one of the two crash states between the marker writes: the finalize
// to 7 applied, CLUSTER_VERSION written, FORMAT not (the writer failed), the node closed. It holds
// ru1Written's documents.
func ru1StateB(t *testing.T) string {
	t.Helper()
	dir := ru1Written(t)
	failed := errors.New("injected: the FORMAT write failed")
	ru1FormatWrites(t, func(string, []byte) error { return failed })
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	ru1Finalize(t, node, 7, 8)
	if got := node.raft.ClusterVersion(); got != 7 {
		t.Errorf("a failed FORMAT raise published version %d, want 6", got)
	}
	ru1Close(t, node)
	writeFormatFile = storage.WriteFileDurably
	if version, format := ru1Markers(dir); version != ru1VersionNext || format != ru1FormatNow {
		t.Fatalf("state B holds %q and %q, want 7 and 14", version, format)
	}
	return dir
}

// TestACrashBetweenTheTwoMarkerWritesFinishesTheRaiseAtTheNextStart (the crash after CLUSTER_VERSION
// is written, before FORMAT): with CLUSTER_VERSION at 7 and FORMAT at 14, the build of the release
// before ({6, 6, 6}) is refused with the cluster version's text and changes nothing; the newer
// build opens, finishes the raise (FORMAT 15), publishes 7 and serves every acknowledged write.
// Against: the raise appended after followVersion's early return, which never finishes once
// CLUSTER_VERSION is already 7.
func TestACrashBetweenTheTwoMarkerWritesFinishesTheRaiseAtTheNextStart(t *testing.T) {
	dir := ru1StateB(t)
	before := ru1Facts(t, dir)
	_, err := ru1Open(t, dir, ru1Range(7, 7, 7), nil) // the build of the release before
	var refusal *cluster.ClusterVersionError
	if !errors.As(err, &refusal) || refusal.Version != 8 {
		t.Fatalf("the build of the release before answered %v, want the 4.4 refusal at version 7", err)
	}
	if after := ru1Facts(t, dir); !reflect.DeepEqual(before, after) {
		t.Errorf("the refused open changed the directory:\n before %v\n after  %v", before, after)
	}
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer ru1Close(t, node)
	if version, format := ru1Markers(dir); version != ru1VersionNext || format != ru1FormatNext || node.raft.ClusterVersion() != 8 {
		t.Errorf("after the restart: %q, %q, published %d; want 7, 15, 7", version, format, node.raft.ClusterVersion())
	}
	ru1ReadsBack(t, node)
}

// TestACrashBeforeTheFirstMarkerWriteRepeatsBothAtTheNextStart (the crash before the first marker
// write): the CLUSTER_VERSION write fails before its rename, so nothing reaches the disk; the
// version stays published at 6 and the markers at 6 and 14. Reopened with the writer restored, the
// replay performs both writes: 7 and 15.
func TestACrashBeforeTheFirstMarkerWriteRepeatsBothAtTheNextStart(t *testing.T) {
	dir := ru1Written(t)
	restore := cluster.SetClusterVersionMarkerHooksForTest(func(string, []byte) error {
		return errors.New("injected: the CLUSTER_VERSION temporary file did not sync")
	}, nil)
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	ru1Finalize(t, node, 7, 8)
	if version, format := ru1Markers(dir); version != ru1VersionNow || format != ru1FormatNow || node.raft.ClusterVersion() != 7 {
		t.Errorf("after the failed write: %q, %q, published %d; want 6, 14, 6", version, format, node.raft.ClusterVersion())
	}
	ru1Close(t, node)
	restore()
	node = ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer ru1Close(t, node)
	if version, format := ru1Markers(dir); version != ru1VersionNext || format != ru1FormatNext || node.raft.ClusterVersion() != 8 {
		t.Errorf("after the restart: %q, %q, published %d; want 7, 15, 7", version, format, node.raft.ClusterVersion())
	}
	ru1ReadsBack(t, node)
}

// TestTheFormatNeverMovesDown: a directory finalized to 7 (FORMAT 15) reopens, and its replay
// passes through the BOOTSTRAP at 6 on the way to 7; FORMAT is never written, and stays 15.
// Against: a raise that writes f(version) whenever the version is followed.
func TestTheFormatNeverMovesDown(t *testing.T) {
	dir := ru1Written(t)
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	ru1Finalize(t, node, 7, 8)
	ru1Close(t, node)
	var mu sync.Mutex
	var written []string
	ru1FormatWrites(t, func(path string, content []byte) error {
		mu.Lock()
		written = append(written, strings.TrimSpace(string(content)))
		mu.Unlock()
		return storage.WriteFileDurably(path, content)
	})
	node = ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer ru1Close(t, node)
	mu.Lock()
	defer mu.Unlock()
	if _, format := ru1Markers(dir); format != ru1FormatNext || len(written) != 0 || node.raft.ClusterVersion() != 8 {
		t.Errorf("after a replay through version 6: FORMAT %q, writes %q, published %d; want 15, none, 7", format, written, node.raft.ClusterVersion())
	}
}

// TestANodeOpensTheFormatItWroteAfterFinalizingToAnInteriorLevel: a one-voter node {6, 8, 6}
// finalizes to 7, an interior level of its range, and its FORMAT says 15. Reopened on the same range it opens, serves every acknowledged write, and is at 7. Against:
// a reader limited to f(Min) and f(Max), which refuses the format its own raise wrote.
func TestANodeOpensTheFormatItWroteAfterFinalizingToAnInteriorLevel(t *testing.T) {
	levels, rows := ru1Range(7, 9, 7), map[uint8]int{8: 16, 9: 17}
	dir := ru1Written(t)
	node := ru1MustOpen(t, dir, levels, rows)
	ru1Finalize(t, node, 7, 8)
	ru1Close(t, node)
	if _, format := ru1Markers(dir); format != ru1FormatNext {
		t.Fatalf("a finalize to 7 left FORMAT %q, want 15", format)
	}
	node = ru1MustOpen(t, dir, levels, rows)
	defer ru1Close(t, node)
	ru1ReadsBack(t, node)
	if got := node.raft.ClusterVersion(); got != 8 {
		t.Fatalf("the reopened node is at version %d, want 8", got)
	}
}

// TestAFormatWriteWhoseDirectorySyncFailedIsRetriedNotTrusted: the first FORMAT write renames into
// place and then fails its directory sync. The version stays published
// at 6; the next applied entry writes FORMAT again, though the file already says 15, because the
// rename is not known durable; once that succeeds 7 is published. Against: a raise that re-reads
// the marker, sees 15 and publishes over a rename that may not survive a crash.
func TestAFormatWriteWhoseDirectorySyncFailedIsRetriedNotTrusted(t *testing.T) {
	dir := ru1Written(t)
	var mu sync.Mutex
	calls := 0
	ru1FormatWrites(t, func(path string, content []byte) error {
		mu.Lock()
		calls++
		first := calls == 1
		mu.Unlock()
		if err := storage.WriteFileDurably(path, content); err != nil {
			return err
		}
		if first {
			return errors.New("injected: syncing the ring directory after the rename failed")
		}
		return nil
	})
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer ru1Close(t, node)
	ru1Finalize(t, node, 7, 8)
	if _, format := ru1Markers(dir); format != ru1FormatNext || node.raft.ClusterVersion() != 7 {
		t.Fatalf("after the failed sync: FORMAT %q, published %d; want the renamed 15 and 6", format, node.raft.ClusterVersion())
	}
	if _, err := node.CreateDatabase(context.Background(), "next"); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 || node.raft.ClusterVersion() != 8 {
		t.Fatalf("after the next entry: %d FORMAT writes, published %d; want the retry (2 writes) and 7", calls, node.raft.ClusterVersion())
	}
}

// TestAFailedClusterVersionWriteIsRetriedAtTheNextAppliedEntry: the CLUSTER_VERSION writer fails
// while a finalize to 7 applies, and keeps failing at the next entry. Both markers stay at 6 and 14
// and 6 stays published (FORMAT is never raised over a CLUSTER_VERSION of 6); once the writer heals
// the next entry writes 7, raises FORMAT to 15 and publishes 7. Against: followVersion recording the
// marker as written (markerAt) when the write failed, so no later entry retries it.
func TestAFailedClusterVersionWriteIsRetriedAtTheNextAppliedEntry(t *testing.T) {
	dir := ru1Written(t)
	var mu sync.Mutex
	failing := true
	restore := cluster.SetClusterVersionMarkerHooksForTest(func(path string, content []byte) error {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return errors.New("injected: the CLUSTER_VERSION write failed")
		}
		return storage.WriteFileDurably(path, content)
	}, nil)
	t.Cleanup(restore)
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer ru1Close(t, node)
	ru1Finalize(t, node, 7, 8)
	check := func(stage, wantVersion, wantFormat string, wantPublished uint8) {
		t.Helper()
		if version, format := ru1Markers(dir); version != wantVersion || format != wantFormat || node.raft.ClusterVersion() != wantPublished {
			t.Fatalf("%s: markers %q and %q, published %d; want %q, %q and %d", stage, version, format, node.raft.ClusterVersion(), wantVersion, wantFormat, wantPublished)
		}
	}
	check("after the failed write", ru1VersionNow, ru1FormatNow, 7)
	if _, err := node.CreateDatabase(context.Background(), "still-failing"); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	check("at the next entry while the write still fails", ru1VersionNow, ru1FormatNow, 7)
	mu.Lock()
	failing = false
	mu.Unlock()
	if _, err := node.CreateDatabase(context.Background(), "healed"); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	check("at the next entry after the writer healed", ru1VersionNext, ru1FormatNext, 8)
}

// TestTheMarkerHookSeamHasNoProductionCaller: SetClusterVersionMarkerHooksForTest swaps two
// package variables of cluster that the FSM goroutine reads, so it is for tests only. Exported
// because the node's tests live here; a caller in a non-test file would let production code swap
// the CLUSTER_VERSION writer. A scan like TestTheMarkerHasOneWriter (a per-instance seam on
// RaftConfig would touch every RaftConfig literal and say less than this scan does).
func TestTheMarkerHookSeamHasNoProductionCaller(t *testing.T) {
	const seam = "SetClusterVersionMarkerHooksForTest"
	root := filepath.Join("..", "..")
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		if strings.Contains(string(raw), seam) && filepath.Base(path) != "clusterversion.go" {
			t.Errorf("%s mentions %s; only cluster/clusterversion.go defines it and only tests call it", path, seam)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestABehindFormatDirectoryIsLeftToTheOpenWhateverClusterVersionItHolds: a directory whose FORMAT
// is below f(Min) is the behind-format refusal's to judge at the open, even when its
// CLUSTER_VERSION is above the build's Max (a lagging member whose crash fell between the two
// marker writes of a finalize past this build). The start's first look returns nil for it; without
// that clause the cluster version's text would replace the keep-the-directory advice.
func TestABehindFormatDirectoryIsLeftToTheOpenWhateverClusterVersionItHolds(t *testing.T) {
	dir := ru1Written(t)
	if err := os.WriteFile(filepath.Join(dir, "CLUSTER_VERSION"), []byte("hoarddb cluster version 10\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	levels, rows := ru1Range(8, 9, 8), ru1Rows(map[uint8]int{8: 16, 9: 17})
	if err := refuseFinalizedRingDirFor(dir, *levels, rows); err != nil {
		t.Fatalf("the start's first look refused a behind-format directory: %v", err)
	}
	var behind *RingFormatBehindRefusal
	if _, err := ru1Open(t, dir, levels, rows); !errors.As(err, &behind) {
		t.Fatalf("the open said %v, want the behind-format refusal", err)
	}
}
