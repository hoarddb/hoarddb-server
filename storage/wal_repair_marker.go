package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// walRepairMarkerName is the transient file a -repair-log run writes before
// it changes the log and removes when it finishes. Its presence makes every
// open refuse with WALRepairUnfinishedError until the repair is run again.
const walRepairMarkerName = "repair-in-progress"

// walRepairMarker is the argument a repair was started with and the aside
// directory it copied the originals to, as read from the marker file.
type walRepairMarker struct {
	Segment  string
	Offset   int64
	AsideDir string
}

// WALRepairUnfinishedError is returned when opening a log finds the marker a
// -repair-log run left before it changed the log. Segment, Offset and
// AsideDir describe the interrupted run; Cause is set when the marker cannot
// be read or parsed, in which case Segment is empty.
type WALRepairUnfinishedError struct {
	Segment    string
	Offset     int64
	AsideDir   string
	MarkerPath string
	Cause      error
}

// Error explains that an interrupted repair keeps the log closed and nothing
// was changed. A readable marker names the interrupted argument, the aside
// copy and the command to finish it; an unreadable marker tells the operator
// to restore the marker with its path and format first.
func (e *WALRepairUnfinishedError) Error() string {
	logDir := filepath.Dir(e.MarkerPath)
	ringDir := filepath.Dir(filepath.Clean(logDir))
	if e.Cause != nil {
		return fmt.Sprintf("a -repair-log run on the log in %s did not finish, and its marker %s cannot be read (%v), so the log was not opened and nothing was changed. Restore the marker %s first as '<segment> <offset> <aside directory>' naming the earlier -repair-log run's aside directory beside %s, then run -repair-log again",
			logDir, e.MarkerPath, e.Cause, e.MarkerPath, ringDir)
	}
	aside := strings.TrimRight(e.AsideDir, string(filepath.Separator))
	return fmt.Sprintf("a -repair-log run on the log in %s did not finish at %s:%d (it had copied the originals to %s/), so the log was not opened and nothing was changed. Run the repair again to finish it, with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d",
		logDir, e.Segment, e.Offset, aside, e.Segment, e.Offset)
}

// Unwrap returns Cause so a test or caller can match a marker read failure.
func (e *WALRepairUnfinishedError) Unwrap() error {
	return e.Cause
}

// WALRepairIncompleteError reports that a repair failed after it had written
// the marker. AsideDir names the copies it made; Cause is the failing call.
type WALRepairIncompleteError struct {
	AsideDir string
	Segment  string
	Offset   int64
	Cause    error
}

// Error states the failing call, that the originals are in the aside
// directory and that running the same repair command finishes it.
func (e *WALRepairIncompleteError) Error() string {
	aside := strings.TrimRight(e.AsideDir, string(filepath.Separator))
	return fmt.Sprintf("%v. The repair did not finish and the node will not start until it does. Nothing is lost: the originals are in %s/. Run the same command again: hoarddb-server -repair-log %s:%d",
		e.Cause, aside, e.Segment, e.Offset)
}

// Unwrap returns Cause so errors.Is and errors.As see the failing call.
func (e *WALRepairIncompleteError) Unwrap() error {
	return e.Cause
}

// walRepairAlreadyCompleteError is the exit-zero result of a repair rerun that
// finds no damage and a marker: the interrupted run's cut already finished or
// its unreadable tail is now the newest segment's torn tail. It matches
// ErrWALNothingToRepair so the server prints the message and exits 0.
type walRepairAlreadyCompleteError struct {
	Segment       string
	Offset        int64
	AsideDir      string
	DiscardedFile string
}

// Error is the completion message the operator sees: it keeps the aside
// directory and discarded list on record before the marker is removed.
func (e *walRepairAlreadyCompleteError) Error() string {
	aside := strings.TrimRight(e.AsideDir, string(filepath.Separator))
	return fmt.Sprintf("the interrupted repair of %s:%d is complete; its aside directory %s/ holds the originals, any later segments it moved aside and the list of discarded entries at %s; start the node as usual",
		e.Segment, e.Offset, aside, e.DiscardedFile)
}

// Unwrap matches ErrWALNothingToRepair, which the server treats as exit 0.
func (e *walRepairAlreadyCompleteError) Unwrap() error {
	return ErrWALNothingToRepair
}

// writeRepairMarker writes the marker durably: one line with the argument and
// the aside directory. WriteFileDurably replaces any earlier run's marker
// atomically.
func writeRepairMarker(dir, segment string, offset int64, asideDir string) error {
	path := filepath.Join(dir, walRepairMarkerName)
	line := fmt.Sprintf("%s %d %s\n", segment, offset, asideDir)
	if err := WriteFileDurably(path, []byte(line)); err != nil {
		return fmt.Errorf("writing the repair marker %s: %w", path, err)
	}
	return nil
}

// readRepairMarker reads the marker in dir. found is true whenever the marker
// exists, including when reading or parsing it fails; cause then says why.
func readRepairMarker(dir string) (marker walRepairMarker, found bool, cause error) {
	path := filepath.Join(dir, walRepairMarkerName)
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return walRepairMarker{}, false, nil
	}
	if err != nil {
		return walRepairMarker{}, true, fmt.Errorf("reading %s: %w", path, err)
	}
	text := strings.TrimSuffix(string(raw), "\n")
	if text == "" || strings.ContainsAny(text, "\r\n") {
		return walRepairMarker{}, true, fmt.Errorf("%s is not one line with a segment, an offset and an aside directory", path)
	}
	parts := strings.SplitN(text, " ", 3)
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return walRepairMarker{}, true, fmt.Errorf("%s is not one line with a segment, an offset and an aside directory", path)
	}
	if _, err := parseWALSegmentIndex(parts[0]); err != nil {
		return walRepairMarker{}, true, fmt.Errorf("%s names %q, which is not a WAL segment: %w", path, parts[0], err)
	}
	offset, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || offset < 0 {
		return walRepairMarker{}, true, fmt.Errorf("%s has offset %q, which is not a non-negative byte offset", path, parts[1])
	}
	return walRepairMarker{Segment: parts[0], Offset: offset, AsideDir: parts[2]}, true, nil
}

// removeRepairMarker removes the marker and fsyncs the log directory through
// sys, so the removal is durable before the repair exits.
func removeRepairMarker(dir string, sys walSyscalls) error {
	path := filepath.Join(dir, walRepairMarkerName)
	if err := sys.remove(path); err != nil {
		return fmt.Errorf("removing the repair marker %s: %w", path, err)
	}
	if err := sys.syncDir(dir); err != nil {
		return fmt.Errorf("making the removal of the repair marker %s durable: %w", path, err)
	}
	return nil
}

// walSegmentPositionBefore reports whether segment a at offset aOffset lies
// earlier in the log than segment b at offset bOffset.
func walSegmentPositionBefore(aSegment string, aOffset int64, bSegment string, bOffset int64) bool {
	aIndex, err := parseWALSegmentIndex(aSegment)
	if err != nil {
		return false
	}
	bIndex, err := parseWALSegmentIndex(bSegment)
	if err != nil {
		return false
	}
	return aIndex < bIndex || (aIndex == bIndex && aOffset < bOffset)
}
