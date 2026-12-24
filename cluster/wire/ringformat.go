package wire

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The ring directory's format marker: one line in <data_dir>/ring/FORMAT, written durably before the first
// Badger or log write and read first at every open. A directory that holds a store and no marker is format 1 by
// definition. The first release (1.1) wrote format 9 and 1.2 format 14; 1.3 reads formats 15 and 16 (a 1.2
// directory is a RingFormatV12Refusal), and a 1.1 directory was taken across to 1.2 with dump and restore. From
// 1.2 on, a build reads the format of every level in the state range it declares, marks a fresh directory with
// the format of its lowest level, and raises the marker when the cluster version it applies rises
// (raiseRingFormat), so a directory of the release before opens in place. The format moves with every state
// level (TestEveryStateLevelBumpBumpsTheRingFormat).
const (
	ringFormat       = 16
	ringFormatFile   = "FORMAT"
	ringFormatPrefix = "hoarddb ring format "
	ringFormatLine   = ringFormatPrefix + "16\n"
)

// ringFormatOfLevel is the ring FORMAT number of each state level. The level numbering restarted
// at 1 in the first release (1.1), which moved the format from the development builds' 8 to 9
// without a level bump, so that the marker refuses their directories. Until the "not loaded
// while ClusterVersion() < Min" hold exists, ensureRingFormat is the only thing that stops a
// build loading a directory written below its range, so every StateLevel bump comes with a
// ringFormat bump and a row here, in the same commit
// (TestEveryStateLevelBumpBumpsTheRingFormat). A row is never edited.
var ringFormatOfLevel = map[uint8]int{
	1: 9,
	2: 10,
	3: 11,
	4: 12,
	5: 13,
	6: 14,
	7: 15,
	8: 16,
}

// holdsLogFormat2 reports whether the log must still write segment headers that release 1.3 reads:
// until the directory's marker is at the format of the level that brought checksummed ones, a member
// can go back to 1.3, and once it is, 1.3 refuses the directory anyway.
func (s *formatState) holdsLogFormat2() bool {
	return s.at < ringFormatOfLevel[cluster.FeatureCheckedLogHeader.Level]
}

// RingFormatOfLevel returns the ring format the build's table records for level, and whether it
// has a row. The harness reads it to give a stand-in for a later build a format for each level the
// build does not know.
func RingFormatOfLevel(level uint8) (int, bool) {
	format, ok := ringFormatOfLevel[level]
	return format, ok
}

// readableRingFormats is the formats a node that declares levels opens: the format of every level
// from Min to Max, interior levels included, because a finalize may stop at any level in the
// range and the node must open the FORMAT its own raise wrote. rows is the build's table with any
// test override on top. A declared level with no row is an error naming it; a zero range, which
// only a test declares, reads the build's own format.
func readableRingFormats(levels cluster.StateRange, rows map[uint8]int) ([]int, error) {
	if levels == (cluster.StateRange{}) {
		return []int{ringFormat}, nil
	}
	if levels.Min > levels.Max {
		return nil, fmt.Errorf("the declared state range %d-%d is empty: Min is above Max", levels.Min, levels.Max)
	}
	formats := make([]int, 0, int(levels.Max-levels.Min)+1)
	for level := int(levels.Min); level <= int(levels.Max); level++ {
		format, ok := rows[uint8(level)]
		if !ok {
			return nil, fmt.Errorf("this build declares state level %d and has no ring format for level %d: add its row to ringFormatOfLevel with the level bump, or set ClusterOptions.RingFormats in a test", level, level)
		}
		formats = append(formats, format)
	}
	return formats, nil
}

// RingFormatRefusal is why OpenNode refused a ring directory of another format. Nothing in the
// directory was read past the marker, changed or deleted. No other build was released, so the
// text names none: it says which format this release reads and what the open found, then the
// fix for the node's kind. A single node starts on an empty ring directory; a cluster member
// is given the member advice and is never told to move its directory aside (BUG-0870).
type RingFormatRefusal struct {
	// Dir is the ring directory.
	Dir string
	// Format is the number the directory is in; empty when the marker does not parse.
	Format string
	// Found is how the format was learned: no marker beside a store, or the marker's line.
	Found string
	// Member is whether the node is configured as a cluster member (NodeConfig.Cluster set).
	Member bool
	// reads is the formats the refusing node opens: f(Min) first, f(Max) last.
	reads []int
}

// Error implements error with the refusal's text. A node that reads one format names it; one
// that reads several names the range.
func (r *RingFormatRefusal) Error() string {
	advice := singleNodeEmptyRingAdvice(r.Dir)
	if r.Member {
		advice = ClusterMemberRingAdvice(r.Dir)
	}
	reads := fmt.Sprintf("the format this release reads, which is format %d", ringFormat)
	if len(r.reads) == 1 {
		reads = fmt.Sprintf("the format this release reads, which is format %d", r.reads[0])
	} else if len(r.reads) > 1 {
		reads = fmt.Sprintf("a format this release reads, which are formats %s", formatSpan(r.reads))
	}
	return fmt.Sprintf("the ring data directory %s is not in %s (%s). "+
		"Nothing in the directory was read, changed or deleted. %s",
		r.Dir, reads, r.Found, advice)
}

// newerThanThisBuild reports whether the directory's marker names a format above every one this
// node reads: one a later release wrote.
func (r *RingFormatRefusal) newerThanThisBuild() bool {
	number, err := strconv.Atoi(r.Format)
	highest := ringFormat
	if len(r.reads) > 0 {
		highest = slices.Max(r.reads)
	}
	return err == nil && number > highest
}

// formatSpan names readable formats from f(Min) to f(Max): "14 to 16".
func formatSpan(reads []int) string {
	return fmt.Sprintf("%d to %d", reads[0], reads[len(reads)-1])
}

// RingFormatV12Refusal is why OpenNode refused a ring directory that hoardDB 1.2 wrote (FORMAT names
// the format of level 6). There is no v1.2 to v1.3 path, so one text serves a single node and a
// member, and it never offers replace-node: every 1.3 node refuses a 1.2 directory, so no
// member could run it. Nothing in the directory was read, changed or deleted.
type RingFormatV12Refusal struct {
	// Dir is the ring directory.
	Dir string
}

// Error implements error.
func (r *RingFormatV12Refusal) Error() string {
	return fmt.Sprintf("the ring data directory %[1]s was written by hoardDB 1.2 (ring format %[3]d), and hoardDB 1.3 cannot open it: "+
		"logins became a challenge-response exchange and the cluster state changed, and there is no upgrade path from 1.2. "+
		"Nothing in the directory was read, changed or deleted. Start this node on an empty data directory (move %[2]s aside; keep it "+
		"if you want the data, which only hoardDB 1.2 can read), set HOARDDB_ROOT_PASSWORD, and create the other accounts again. "+
		"In a cluster, do this on every node and form the cluster again; the replace-node command cannot help, because every 1.3 node "+
		"refuses a 1.2 directory", r.Dir, filepath.Dir(r.Dir), ringFormatOfLevel[v12Level])
}

// v12Level is the state level hoardDB 1.2 shipped at.
const v12Level uint8 = 6

// RingFormatBehindRefusal is why OpenNode refused a directory whose FORMAT is a format of the
// rolling line (1.2's or later) below the format of the lowest level this node declares. No local
// file judges the lower bound: the directory may be a member that was down while the cluster was
// finalized past it, which the cluster's entries bring up on the build that wrote it. So the text
// says to keep the directory and start that release on it once; it never gives the empty-directory
// or replace-node advice, which would abandon the data of a database kept at one copy.
type RingFormatBehindRefusal struct {
	// Dir is the ring directory.
	Dir string
	// Format is the number FORMAT holds.
	Format int
	// Release names what to start on the directory once: "release <R>", or "the release that
	// wrote it" while the release table records none for the format's level.
	Release string
	// reads is the formats the refusing node opens: f(Min) first, f(Max) last.
	reads []int
}

// Error implements error.
func (r *RingFormatBehindRefusal) Error() string {
	reads := "format " + strconv.Itoa(r.reads[0])
	if len(r.reads) > 1 {
		reads = "formats " + formatSpan(r.reads)
	}
	return fmt.Sprintf("the ring data directory %s is in ring format %d, and this release reads %s: the directory was last run "+
		"by an earlier release, and if it belongs to a cluster member that was down while the cluster was finalized, the cluster "+
		"can still bring it up. Nothing in the directory was read, changed or deleted. Keep this directory: start %s on it once, "+
		"so it applies the cluster's finalize and raises its format, then start this release on it. hoarddb-server -v prints the "+
		"state_range of each build.",
		r.Dir, r.Format, reads, r.Release)
}

// ringFormatRule is what a node's declared range makes of the FORMAT marker: the formats it reads,
// the one it marks a fresh directory with, and the table the behind-format text names a release
// from.
type ringFormatRule struct {
	// reads is f(l) for every declared level l from Min to Max, in level order.
	reads []int
	// rows is the level-to-format table the node opened with.
	rows map[uint8]int
	// min is the lowest level the node declares: the cluster is finalized to it or later.
	min uint8
}

// newRingFormatRule is the rule of a node declaring levels with rows.
func newRingFormatRule(levels cluster.StateRange, rows map[uint8]int) (ringFormatRule, error) {
	reads, err := readableRingFormats(levels, rows)
	if err != nil {
		return ringFormatRule{}, err
	}
	return ringFormatRule{reads: reads, rows: rows, min: levels.Min}, nil
}

// fresh is the format a fresh directory is marked with: f(Min), what a node with no state writes.
func (r ringFormatRule) fresh() int { return r.reads[0] }

// releaseBehind names the release to start on a directory behind the format of Min: the release
// of the refusing node's Min, or "the release that wrote it" while none is recorded. The release
// that carries Min is meant to span the level before it, so it is the build that reads the directory's format and
// can apply the cluster's finalize to Min; the release of the highest level at or below the found
// format cannot (a {6, 6, 6} build never applies a finalize to 7 and cannot connect to {7, 8, 7}
// peers).
func (r ringFormatRule) releaseBehind() string {
	if release := cluster.ReleaseOf(r.min); release != "" {
		return "release " + release
	}
	return "the release that wrote it"
}

// ringFormatLineOf is the marker's canonical line for format.
func ringFormatLineOf(format int) string {
	return ringFormatPrefix + strconv.Itoa(format) + "\n"
}

// RefuseFinalizedRingDir is the start's first look at the ring directory, before the server opens
// its node store or writes anything under the data directory. It reads files only. A directory
// whose cluster version is above this build's is refused with the cluster version's text (4.4),
// unless its FORMAT marker names an older or unreadable format: that directory keeps OpenNode's
// format refusal, which decides everything else
// (TestAFormat8DirectoryIsRefusedForItsFormatWhateverClusterVersionItHolds), and the start reaches
// it as before. The one exception is a 1.2 marker, refused here: a 1.2 directory's start used to
// read a format-1 users file first, whose advice was to start again on the same directory, which
// the ring then refused (BUG-1056). A directory that does not exist, or holds no marker, is judged
// by the cluster version alone. The start runs the build's own range, so the rule is the build's.
func RefuseFinalizedRingDir(dir string) error {
	return refuseFinalizedRingDirFor(dir, cluster.BuildStateRange(), ringFormatOfLevel)
}

// refuseFinalizedRingDirFor is RefuseFinalizedRingDir for a node declaring levels with rows, so a
// test can state a range the build does not declare.
func refuseFinalizedRingDirFor(dir string, levels cluster.StateRange, rows map[uint8]int) error {
	marker := filepath.Join(dir, ringFormatFile)
	raw, err := os.ReadFile(marker)
	switch {
	case err == nil:
		rule, ruleErr := newRingFormatRule(levels, rows)
		if ruleErr != nil {
			return fmt.Errorf("reading the ring format marker %s: %w", marker, ruleErr)
		}
		_, checkErr := checkRingMarker(dir, string(raw), rule)
		var refusal *RingFormatRefusal
		var behind *RingFormatBehindRefusal
		var v12 *RingFormatV12Refusal
		if errors.As(checkErr, &v12) {
			// Refused here, not left to OpenNode: the users file is loaded before the node opens,
			// and its format-1 text sends the operator to a start on this same directory, which
			// the ring refuses (BUG-1056). Read-only: the marker was all that was read.
			return checkErr
		}
		if errors.As(checkErr, &behind) || (errors.As(checkErr, &refusal) && !refusal.newerThanThisBuild()) {
			return nil
		}
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("reading the ring format marker %s: %w", marker, err)
	}
	if err := cluster.CheckDataDirClusterVersion(dir, levels); err != nil {
		return fmt.Errorf("refusing the data directory: %w", err)
	}
	return nil
}

// formatState is what the FSM's raise knows of the FORMAT marker. at is the number the marker held
// at the open and, after that, the number of the last write that returned success: never a number
// re-read from the file, because after a write whose rename landed and whose directory sync failed
// the file may already name the new format while the write is not durable. Touched by OpenNode
// before the Raft starts and then on the FSM goroutine only.
type formatState struct {
	at   int
	rows map[uint8]int
	// live mirrors at for a metrics scrape, which reads off the FSM goroutine.
	live atomic.Int64
}

// writeFormatFile writes the FORMAT marker for the raise: storage.WriteFileDurably (temporary file,
// fsync, rename, directory fsync). A variable so the crash tests can fail it.
var writeFormatFile = storage.WriteFileDurably

// raiseRingFormat raises the FORMAT marker in dir to the format of version when that is above the
// format the directory holds: FORMAT is f(max(V, Min)) and never moves down. It is the node's
// RaftConfig.RaiseFormat, called after CLUSTER_VERSION is durable and before the version is
// published. state.at moves only after a successful durable write, so a failed one is retried at
// the next applied entry. A version with no row is an error; OpenNode refuses a declared level
// with no row and the apply refuses a version above Max, so no version in range reaches it.
func raiseRingFormat(dir string, state *formatState, version uint8) error {
	target, ok := state.rows[version]
	if !ok {
		return fmt.Errorf("raising the ring format to cluster version %d: this build has no ring format for that level", version)
	}
	if target <= state.at {
		return nil
	}
	marker := filepath.Join(dir, ringFormatFile)
	if err := writeFormatFile(marker, []byte(ringFormatLineOf(target))); err != nil {
		return fmt.Errorf("raising the ring format marker %s to format %d: %w", marker, target, err)
	}
	state.at = target
	state.live.Store(int64(target))
	return nil
}

// beforeStoreOpen, when set, runs right before the node opens Badger: the seam the marker
// test uses to see that FORMAT is on disk before the first store write. Nil in production.
var beforeStoreOpen func(dir string)

// ensureRingFormat is the open's first act: it reads the marker and refuses a directory of a format
// rule does not read, or an unreadable one, and writes the marker into a fresh one. It returns the
// format the directory is in. The table: no marker beside a badger/ or wal/ with content is format
// 1; no marker and no store is fresh (a raft/ or an incarnation record alone is fresh too, since
// this slice leaves the Raft state's format alone) and is marked f(Min); the marker's own line
// decides the rest, and a marker is never rewritten here.
func ensureRingFormat(dir string, rule ringFormatRule) (int, error) {
	marker := filepath.Join(dir, ringFormatFile)
	raw, err := os.ReadFile(marker)
	switch {
	case err == nil:
		return checkRingMarker(dir, string(raw), rule)
	case !errors.Is(err, os.ErrNotExist):
		return 0, fmt.Errorf("reading the ring format marker %s: %w", marker, err)
	}
	for _, part := range []string{"badger", "wal"} {
		populated, err := directoryHasEntries(filepath.Join(dir, part))
		if err != nil {
			return 0, err
		}
		if populated {
			return 0, &RingFormatRefusal{Dir: dir, Format: "1", Found: "no FORMAT file and a store is present", reads: rule.reads}
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, fmt.Errorf("creating the ring directory %s: %w", dir, err)
	}
	if err := storage.WriteFileDurably(marker, []byte(ringFormatLineOf(rule.fresh()))); err != nil {
		return 0, fmt.Errorf("writing the ring format marker %s: %w", marker, err)
	}
	return rule.fresh(), nil
}

// checkRingMarker judges the marker's content and returns its format: the canonical line of a
// format rule reads proceeds; a canonical number of the rolling line (1.2's format or later) below
// f(Min) is the behind-format refusal; any other canonical number is refused naming it (a number in
// a gap of the table is unknown, not newer); anything else (a leading zero or sign, a missing
// newline, extra text) is refused as unknown, naming what was read.
func checkRingMarker(dir, content string, rule ringFormatRule) (int, error) {
	found := "FORMAT says: " + strings.TrimSpace(content)
	line, hasNewline := strings.CutSuffix(content, "\n")
	digits, hasPrefix := strings.CutPrefix(line, ringFormatPrefix)
	number, err := strconv.Atoi(digits)
	if !hasNewline || !hasPrefix || err != nil || number < 1 || strconv.Itoa(number) != digits {
		return 0, &RingFormatRefusal{Dir: dir, Format: "", Found: found, reads: rule.reads}
	}
	if slices.Contains(rule.reads, number) {
		return number, nil
	}
	if number == ringFormatOfLevel[v12Level] {
		return 0, &RingFormatV12Refusal{Dir: dir}
	}
	if firstRolling, ok := rule.rows[cluster.FirstRollingLevel()]; ok && number >= firstRolling && number < rule.fresh() {
		return 0, &RingFormatBehindRefusal{Dir: dir, Format: number, Release: rule.releaseBehind(), reads: rule.reads}
	}
	return 0, &RingFormatRefusal{Dir: dir, Format: digits, Found: found, reads: rule.reads}
}

// directoryHasEntries reports whether path holds a store: a directory with at least one
// entry, or a file where the directory should be (still not a fresh ring). A path that does
// not exist has none.
func directoryHasEntries(path string) (bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("looking at %s to learn the ring format: %w", path, err)
	}
	if !info.IsDir() {
		return true, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return false, fmt.Errorf("listing %s to learn the ring format: %w", path, err)
	}
	return len(entries) > 0, nil
}
