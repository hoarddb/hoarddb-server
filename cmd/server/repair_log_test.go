package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestRepairLogCutsPrintsAndExits: the -repair-log flag runs the explicit
// offline repair on a stopped node's real data directory, prints each discarded
// entry once and the summary, exits 0, and leaves the aside directory 0700 with
// its files 0600. A rerun on the repaired log also exits 0.
func TestRepairLogCutsPrintsAndExits(t *testing.T) {
	binary := buildServerBinary(t)
	cfg := clusterStartConfig(t, "node-a")
	cfg.Storage.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.Server.RootPassword = startRootPassword
	srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatal(err)
	}
	startedOnceWithRoot(t, srv, "admin", startRootPassword)

	segment, offset, damaged := damageCmdServerRepairLog(t, cfg.Storage.DataDir)
	environment := repairLogEnvironment(cfg)
	output, err := runServerToExit(t, binary, t.TempDir(), environment, "-repair-log", fmt.Sprintf("%s:%d", segment, offset))
	if err != nil {
		t.Fatalf("-repair-log %s:%d: %v\n%s", segment, offset, err, output)
	}

	ringDir := filepath.Join(cfg.Storage.DataDir, "ring")
	asides, globErr := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
	if globErr != nil {
		t.Fatalf("globbing for the repair aside directory: %v", globErr)
	}
	if len(asides) != 1 {
		t.Fatalf("repair created %d wal-repair-* directories, want 1: %v", len(asides), asides)
	}
	aside := asides[0]
	asideInfo, statErr := os.Stat(aside)
	if statErr != nil {
		t.Fatalf("stat %s: %v", aside, statErr)
	}
	if perm := asideInfo.Mode().Perm(); perm != 0o700 {
		t.Errorf("aside directory %s has mode %04o, want 0700", aside, perm)
	}

	entries, readDirErr := os.ReadDir(aside)
	if readDirErr != nil {
		t.Fatalf("listing %s: %v", aside, readDirErr)
	}
	found := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() {
			t.Errorf("the aside directory holds a directory %q", entry.Name())
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			t.Fatalf("stat %s: %v", filepath.Join(aside, entry.Name()), infoErr)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("aside file %s has mode %04o, want 0600", entry.Name(), perm)
		}
		found[entry.Name()] = true
	}
	for _, name := range []string{segment, "incarnation.bson", "discarded.txt"} {
		if !found[name] {
			t.Errorf("the aside directory %s is missing %s; it holds %v", aside, name, found)
		}
	}
	copied, readErr := os.ReadFile(filepath.Join(aside, segment))
	if readErr != nil {
		t.Fatalf("reading the aside copy of %s: %v", segment, readErr)
	}
	if !bytes.Equal(copied, damaged) {
		t.Errorf("the aside copy of %s differs from the damaged segment (%d bytes, want %d)", segment, len(copied), len(damaged))
	}
	segAfter, statErr := os.Stat(filepath.Join(ringDir, "wal", segment))
	if statErr != nil {
		t.Fatalf("stat %s after the repair: %v", segment, statErr)
	}
	if segAfter.Size() != offset {
		t.Errorf("%s is %d bytes after the repair, want %d (the cut offset)", segment, segAfter.Size(), offset)
	}

	discarded, readErr := os.ReadFile(filepath.Join(aside, "discarded.txt"))
	if readErr != nil {
		t.Fatalf("reading discarded.txt: %v", readErr)
	}
	discardedText := string(discarded)
	if discardedText == "" {
		t.Fatal("discarded.txt is empty")
	}
	if !strings.Contains(output, discardedText) {
		t.Errorf("stdout does not carry the discarded listing:\n%s", output)
	}
	if strings.Contains(discardedText, "vvvvvvvv") {
		t.Error("discarded.txt printed an entry value")
	}

	frameCount, firstSeq, lastSeq, unreadable := parseDiscardedListing(t, discardedText)
	if frameCount == 0 {
		t.Fatal("the damaged log has no discarded whole entry to summarise")
	}
	summaryRE := regexp.MustCompile(`^repair-log: cut ` + regexp.QuoteMeta(segment) +
		` at offset ` + strconv.FormatInt(offset, 10) +
		`, after sequence ([0-9]+) \(every entry up to it is kept\); moved 0 later segments; discarded ` + strconv.Itoa(frameCount) +
		` whole entries \(sequences ` + strconv.FormatUint(firstSeq, 10) + ` to ` + strconv.FormatUint(lastSeq, 10) +
		`\) and ` + strconv.FormatInt(unreadable, 10) + ` unreadable bytes\. No sequence up to ([0-9]+) will be used again\. ` +
		`The original files and the list of discarded entries \(plaintext, no values\) are in ` + regexp.QuoteMeta(aside) +
		`/ \(keep them until the node is healthy\)\. Start the node as usual, with the same -config and environment\.$`)
	matched := false
	for _, line := range strings.Split(output, "\n") {
		match := summaryRE.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		matched = true
		if seq, parseErr := strconv.ParseUint(match[1], 10, 64); parseErr != nil || seq == 0 {
			t.Errorf("the summary's last good sequence %q is not a sequence", match[1])
		}
		through, parseErr := strconv.ParseUint(match[2], 10, 64)
		if parseErr != nil || through < lastSeq {
			t.Errorf("the summary's skip end %q is below the highest discarded sequence %d", match[2], lastSeq)
		}
	}
	if !matched {
		t.Fatalf("no summary line matching the expected text in output:\n%s", output)
	}

	rerunOut, rerunErr := runServerToExit(t, binary, t.TempDir(), environment, "-repair-log", fmt.Sprintf("%s:%d", segment, offset))
	if rerunErr != nil {
		t.Fatalf("-repair-log rerun after the repair: %v\n%s", rerunErr, rerunOut)
	}
	wantRerun := fmt.Sprintf("the log in %s has no damaged entry; nothing to repair", filepath.Join(ringDir, "wal"))
	if !strings.Contains(rerunOut, wantRerun) {
		t.Errorf("the rerun output does not say %q:\n%s", wantRerun, rerunOut)
	}
	again, globErr := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
	if globErr != nil {
		t.Fatalf("globbing for repair aside directories after the rerun: %v", globErr)
	}
	if len(again) != 1 {
		t.Errorf("the rerun created another aside directory: %v", again)
	}
}

// repairLogEnvironment is the configuration of the prepared node passed to the
// server binary as its environment.
func repairLogEnvironment(cfg *config.Config) []string {
	return serverEnvironment(
		"HOARDDB_DATA_DIR="+cfg.Storage.DataDir,
		"HOARDDB_LISTEN="+cfg.Server.Listen,
		"HOARDDB_TCP_LISTEN="+cfg.TCP.Listen,
		"HOARDDB_CLUSTER_ENABLED=true",
		"HOARDDB_NODE_ID="+cfg.Server.NodeID,
		"HOARDDB_METRICS_ENABLED=false",
	)
}

// damageCmdServerRepairLog appends whole ring-shaped entries to the stopped
// node's active log segment, then flips one byte inside a middle entry so whole
// frames follow the damage. It returns the segment name, the damaged offset and
// the segment's bytes after the damage.
func damageCmdServerRepairLog(t *testing.T, dataDir string) (string, int64, []byte) {
	t.Helper()
	walDir := filepath.Join(dataDir, "ring", "wal")
	wal, err := storage.OpenWAL(walDir, nil)
	if err != nil {
		t.Fatalf("opening the node log to add entries: %v", err)
	}
	for i := 0; i < 6; i++ {
		if _, err := wal.Append("", 1, storage.PositionKey(7, 2, storage.LogPosition{Epoch: 1, Seq: uint64(100 + i)}), bytes.Repeat([]byte("v"), 64)); err != nil {
			_ = wal.Close()
			t.Fatalf("appending entry %d to the node log: %v", i, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("closing the node log after adding entries: %v", err)
	}

	matches, err := filepath.Glob(filepath.Join(walDir, "wal_*.log"))
	if err != nil {
		t.Fatalf("listing the node's WAL segments: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("no WAL segment under %s", walDir)
	}
	sort.Strings(matches)
	path := matches[len(matches)-1]
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if !storage.IsPlainWALSegmentHeader(raw) {
		t.Fatalf("SCENARIO NOT REACHED: %s is not a plain segment with a header", path)
	}
	offsets := cmdRepairPlainEntryOffsets(raw)
	if len(offsets) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: %s holds %d entries, want a middle one with a whole entry after it", path, len(offsets))
	}
	index := len(offsets) - 2
	for index >= 1 && (offsets[index]+20 >= offsets[index+1] || offsets[index]+20 >= len(raw)) {
		index--
	}
	if index < 1 {
		t.Fatalf("SCENARIO NOT REACHED: no middle entry of %s is long enough to damage at +20", path)
	}
	damaged := append([]byte(nil), raw...)
	damaged[offsets[index]+20] ^= 0xff
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatalf("writing the damaged segment %s: %v", path, err)
	}
	return filepath.Base(path), int64(offsets[index]), damaged
}

// cmdRepairPlainEntryOffsets walks the plain frames of raw and returns
// each entry's offset.
func cmdRepairPlainEntryOffsets(raw []byte) []int {
	var offsets []int
	pos := 24
	if raw[6]&0x04 != 0 { // segment format 3
		pos = storage.WALSegmentHeaderLen
	}
	for pos+8 <= len(raw) {
		length := int(uint32(binary.BigEndian.Uint64(raw[pos:])))
		if length == 0 || pos+8+length > len(raw) {
			break
		}
		offsets = append(offsets, pos)
		pos += 8 + length
	}
	return offsets
}

// parseDiscardedListing counts the whole frames and the unreadable bytes in a
// discarded.txt listing, and returns the lowest and highest frame sequence.
func parseDiscardedListing(t *testing.T, listing string) (count int, first, last uint64, unreadable int64) {
	t.Helper()
	bytesRE := regexp.MustCompile(`\((\d+) bytes(?:; the damaged entry)?\)`)
	for _, line := range strings.Split(strings.TrimSuffix(listing, "\n"), "\n") {
		switch {
		case strings.HasPrefix(line, "discard sequence "):
			rest, ok := strings.CutPrefix(line, "discard sequence ")
			if !ok {
				t.Fatalf("malformed sequence line %q", line)
			}
			seqText, _, ok := strings.Cut(rest, ":")
			if !ok {
				t.Fatalf("sequence line has no colon: %q", line)
			}
			seq, err := strconv.ParseUint(seqText, 10, 64)
			if err != nil {
				t.Fatalf("parsing sequence of %q: %v", line, err)
			}
			if count == 0 || seq < first {
				first = seq
			}
			if seq > last {
				last = seq
			}
			count++
		case strings.HasPrefix(line, "discard unreadable bytes: "):
			match := bytesRE.FindStringSubmatch(line)
			if match == nil {
				t.Fatalf("unreadable line has no byte count: %q", line)
			}
			n, err := strconv.ParseInt(match[1], 10, 64)
			if err != nil {
				t.Fatalf("parsing byte count of %q: %v", line, err)
			}
			unreadable += n
		default:
			t.Fatalf("unexpected line in discarded.txt: %q", line)
		}
	}
	return count, first, last, unreadable
}
