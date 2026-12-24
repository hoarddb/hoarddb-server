package cli

import (
	"fmt"
	"io"
	"strings"
	"sync"
)

// The what words of a left_out entry. A restore repeats every entry, so nothing a
// dump knows it did not carry is silent.
const (
	leftOutQueueMessages = "queue-messages"
	leftOutQueueChanged  = "queue-changed"
	leftOutDeadLink      = "dead-link"
	leftOutUsers         = "users"
	leftOutDroppedBucket = "dropped-bucket"
	leftOutNotInSnapshot = "not-in-snapshot"
)

// leftOutPlaceCap is how many places one entry names; the rest are counted in where_more, so
// the list is O(kinds x 100) whatever the bucket count.
const leftOutPlaceCap = 100

// leftOutDeadLinkLimit is how many dead links the file names: about 40 bytes each, so a
// record of 8 MiB at the most.
const leftOutDeadLinkLimit = 200_000

// leftOutPrintedPlaces is how many places one printed line names before "and N more".
const leftOutPrintedPlaces = 5

// The sentences of the entries this build writes. The queue sentences are the line 1.1
// printed (dumpfile.go), so a script that matched it still does.
const (
	leftOutUsersWhy         = "User accounts are not in this file: this version of hoarddb does not dump them."
	leftOutUsersFix         = "Create the accounts again on the target cluster after the restore."
	leftOutDroppedBucketWhy = "Buckets that were being dropped, or were dropped while the dump read them, are not in this file or are only partly in it (the warnings above say which part)."
	leftOutDroppedBucketFix = "If the drop was not meant, restore those buckets from an earlier dump."
)

// The not-in-snapshot entry: buckets the dump's snapshot does not hold under their present name.
const (
	leftOutNotInSnapshotWhy = "Buckets that were created, dropped, or dropped and created again after the dump took its snapshot have no documents, or only some, in this file (the warnings above name each)."
	leftOutNotInSnapshotFix = "Dump again to have the buckets that exist now whole."
)

// The queue-changed entry: a settle loop met a field whose count fell or kept rising, which
// means a consumer or a writer is running or elements expired.
const (
	leftOutQueueChangedWhy = "A queue field changed while the dump settled it (a consumer or writer is running, or elements expired), so messages that were under a lease may be missing from the fields named here."
	leftOutQueueChangedFix = "Stop the consumers and writers of those fields, then dump again with --settle-queues."
)

// The dead-link entry: fields whose link points at a bucket that is gone. Restore creates
// them without the link, and says so once per field.
const (
	leftOutDeadLinkWhy = "A field links to a bucket that no longer exists, or that this session may not see, so its link points at nothing; the field is in the file with its elements."
	leftOutDeadLinkFix = "Restore creates each field without its link and prints a line for it; no stored element is lost."
)

// The queue-messages entry of a settled dump: what settling cannot carry.
const (
	leftOutSettledQueueWhy = "Queue messages that were under a lease that had not run out, and dead-lettered messages, are not in this file; messages whose lease had run out were given back and are usually in it, but some may be missing (the settle can stop early)."
	leftOutSettledQueueFix = "Let consumers acknowledge or release their messages and wait out the longest lease before dumping; handle dead letters first."
)

// leftOutNothingLine is what a run that left nothing out prints instead of the list.
const leftOutNothingLine = "Nothing this session could read was left out."

// leftOutHeading starts the list a dump prints at its end.
const leftOutHeading = "Left out of this file:"

// leftOutList is what a dump knows it did not carry: at most one entry per what, each with at
// most leftOutPlaceCap places. The entry readers of a parallel dump add to it, so it is guarded.
type leftOutList struct {
	mu      sync.Mutex
	entries []dumpLeftOut
}

// add records one place of what, with the sentences an entry of that what carries. An empty
// place adds the entry without a place (the users entry names none).
func (l *leftOutList) add(what, why, fix, place string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	index := -1
	for position, entry := range l.entries {
		if entry.What == what {
			index = position
			break
		}
	}
	if index < 0 {
		l.entries = append(l.entries, dumpLeftOut{What: what, Why: why, Fix: fix, Where: []string{}})
		index = len(l.entries) - 1
	}
	if place == "" {
		return
	}
	entry := &l.entries[index]
	// The dead-link entry is the set restore acts on, not a sample: a field left out of it is
	// restored with a link that cannot be created, and the file is refused. Only the printed
	// list is short (leftOutPrintedPlaces). A dump with more dead links than leftOutDeadLinkLimit
	// stops instead (resolveDeadLinks), so the record stays far below the record bound.
	limit := leftOutPlaceCap
	if what == leftOutDeadLink {
		limit = leftOutDeadLinkLimit
	}
	if len(entry.Where) < limit {
		entry.Where = append(entry.Where, place)
		return
	}
	entry.WhereMore++
}

// entry is a copy of the entry of one what, or nil.
func (l *leftOutList) entry(what string) *dumpLeftOut {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, entry := range l.entries {
		if entry.What == what {
			copied := entry
			return &copied
		}
	}
	return nil
}

// list returns a copy of the entries, never nil, for the totals record and --json.
func (l *leftOutList) list() []dumpLeftOut {
	l.mu.Lock()
	defer l.mu.Unlock()
	copied := make([]dumpLeftOut, len(l.entries))
	for index, entry := range l.entries {
		copied[index] = entry
		copied[index].Where = append([]string{}, entry.Where...)
	}
	return copied
}

// printLeftOut writes the list under heading, one line per entry: why, then fix, then up to
// leftOutPrintedPlaces places and "and N more". A caller with an empty list prints its own
// line instead.
func printLeftOut(out io.Writer, heading string, entries []dumpLeftOut) {
	_, _ = fmt.Fprintln(out, heading)
	for _, entry := range entries {
		line := terminalSafeText(entry.Why + " " + entry.Fix)
		if places := leftOutPlacesText(entry); places != "" {
			line += " (" + places + ")"
		}
		_, _ = fmt.Fprintf(out, "  %s: %s\n", terminalSafeText(entry.What), line)
	}
}

// printDumpLeftOut is what restore and restore --verify say about what the file left out:
// a version 2 file's list (or that it left nothing out), and for a version 1 file the line
// that it keeps no list, with 1.1's queue sentence when it declares a queue field.
func printDumpLeftOut(out io.Writer, verification dumpVerification) {
	if verification.Totals == nil {
		_, _ = fmt.Fprintln(out, restoreFormatOneLine)
		if verification.HasQueueField {
			_, _ = fmt.Fprintln(out, restoreQueueLeftOutLine)
		}
		return
	}
	if len(verification.Totals.LeftOut) == 0 {
		_, _ = fmt.Fprintln(out, restoreNothingLeftOutLine)
		return
	}
	printLeftOut(out, restoreLeftOutHeading, verification.Totals.LeftOut)
}

// dumpLeftOutOf is the --json left_out of a verified file: the totals' list, empty and never
// null for a version 1 file.
func dumpLeftOutOf(verification dumpVerification) []dumpLeftOut {
	if verification.Totals == nil {
		return []dumpLeftOut{}
	}
	return verification.Totals.LeftOut
}

// leftOutPlacesText names the first places of an entry and counts the rest, the ones beyond
// the record's cap included.
func leftOutPlacesText(entry dumpLeftOut) string {
	shown := entry.Where[:min(len(entry.Where), leftOutPrintedPlaces)]
	if len(shown) == 0 {
		return ""
	}
	quoted := make([]string, len(shown))
	for index, place := range shown {
		quoted[index] = terminalSafeText(place)
	}
	text := strings.Join(quoted, ", ")
	if more := int64(len(entry.Where)-len(shown)) + entry.WhereMore; more > 0 {
		text += fmt.Sprintf(", and %s more", formatCount(more))
	}
	return text
}
