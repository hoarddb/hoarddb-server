package storage

import (
	"bufio"
	"crypto/cipher"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// ErrWALNothingToRepair reports a log with no damaged entry: a rerun after a
// completed repair, or a log whose only trailing bytes are a torn tail the
// open cuts itself.
var ErrWALNothingToRepair = errors.New("nothing to repair")

// RepairRequest names the damage an operator confirmed from the refusal and
// where the listing of what will be discarded goes.
type RepairRequest struct {
	// Segment is the segment file name the refusal printed, e.g. wal_00014.log.
	Segment string
	// Offset is the entry offset the refusal printed.
	Offset int64
	// Output receives the discarded-record listing, the same text written to
	// discarded.txt in the aside directory. Nil writes only discarded.txt.
	Output io.Writer
}

// RepairFrame is one whole WAL frame the repair found in the discarded part of
// the log. PositionKey is true when Key decodes as a retained-log position key
// (PositionKey): then Slot, Database and Position carry its fields.
type RepairFrame struct {
	Segment     string
	Offset      int64
	Size        int64
	Seq         uint64
	Op          byte
	Key         []byte
	PositionKey bool
	Slot        uint16
	Database    uint64
	Position    LogPosition
	// Sealed is true when the key came from a sealed segment, so a
	// non-position key is shown by its length only.
	Sealed bool
}

// RepairRun is one unreadable run of bytes the repair discards. Start and End
// are inclusive byte offsets. DamagedEntry marks the run that starts at the
// first damage, which holds the damaged entry itself. Zeroed marks a run that
// read back as zeros after the entries of a segment below the newest.
type RepairRun struct {
	Segment      string
	Start        int64
	End          int64
	DamagedEntry bool
	Zeroed       bool
	// HeaderDamaged marks a run that starts at a damaged segment header and
	// covers every entry after it (BUG-1264).
	HeaderDamaged bool
}

// RepairResult is what RepairWAL verified, listed and cut.
type RepairResult struct {
	Segment        string
	Offset         int64
	LastGoodSeq    uint64
	LastGoodOffset int64
	// Frames and Runs are the first repairResultCap whole frames and
	// unreadable runs discarded; discarded.txt lists every one. The counts
	// below cover them all.
	Frames []RepairFrame
	Runs   []RepairRun
	// DiscardedFrames is the number of whole frames discarded, with the lowest
	// and highest of their sequences, and UnreadableBytes the bytes of every
	// unreadable and zeroed run.
	DiscardedFrames   int
	FirstDiscardedSeq uint64
	LastDiscardedSeq  uint64
	UnreadableBytes   int64
	AsideDir          string
	DiscardedFile     string
	// SkipThrough is the last sequence the repair's skip passes over.
	SkipThrough uint64
	// LaterSegments is how many segments after the damaged one were moved
	// into AsideDir.
	LaterSegments int
}

// errRepairNoLogKeys marks a sealed segment the repair was offered no keys
// for; adviseRepairKeys adds the command to run with the node's own config.
var errRepairNoLogKeys = errors.New("no log keys were given")

// adviseRepairKeys ends a missing-key refusal with the operator's command:
// the keys come from the node's -config and environment, so the fix is the
// same command run with them. Both callers refuse before the repair writes
// anything, so the text can say nothing was changed. Other errors pass as is.
func adviseRepairKeys(err error, command string) error {
	if !errors.Is(err, errRepairNoLogKeys) {
		return err
	}
	return fmt.Errorf("%w; nothing was changed. Run the repair again with the same -config and environment the node starts with: %s", err, command)
}

// walRepairNow is the clock for the aside directory's UTC stamp; a test seam.
var walRepairNow = time.Now

// repairSegmentInfo is one segment's state in the verify walk.
type repairSegmentInfo struct {
	ref            segmentRef
	path           string
	size           int64
	format         walSegmentFormat
	prevSeq        uint64
	scanned        walScanResult
	extentEnd      int64
	probe          walProbeResult
	lastGoodSeq    uint64
	lastGoodOffset int64
	damageOffset   int64
	// headerDamage is set when the segment's header is damaged: the segment
	// is not scanned, and the damage is at offset 0 (BUG-1264).
	headerDamage string
}

// RepairWAL verifies the logged damage, lists every discarded frame once,
// records a skip through the discarded sequences (merged into any it touches),
// and cuts the damaged segment at the first damaged entry. It shares the
// bounded probe of the open. Before cutting it writes the listing to
// discarded.txt in a new wal-repair-<UTC> directory beside the WAL directory.
//
// The request's segment and offset must name the first damage; any other
// argument, a format-1 segment, and a log with no damage are refused without
// changing a file.
func RepairWAL(dir string, keys WALKeySource, req RepairRequest) (RepairResult, error) {
	command := fmt.Sprintf("hoarddb-server -repair-log %s:%d", req.Segment, req.Offset)
	record, found, err := loadIncarnationChain(dir)
	if err != nil {
		return RepairResult{}, err
	}
	infos, err := listRepairSegments(dir, keys, &record.rules)
	if err != nil {
		return RepairResult{}, adviseRepairKeys(err, command)
	}
	floor := record.floor()
	sys := walSyscallsAtOpen()
	damageIdx, err := verifyRepairSegments(repairLog(dir, keys, record.rules), infos, floor)
	if err != nil {
		return RepairResult{}, err
	}
	marker, marked, markerErr := readRepairMarker(dir)
	if marked && markerErr != nil {
		ringDir := filepath.Dir(filepath.Clean(dir))
		return RepairResult{}, fmt.Errorf("cannot repair the log in %s: the repair marker cannot be read (%w), so an earlier -repair-log run's aside directory is unknown and the later segments it moved would be left out of the listing. Restore %s as '<segment> <offset> <aside directory>' naming the earlier aside directory beside %s, then run the same command again: %s (nothing was changed)",
			dir, markerErr, filepath.Join(dir, walRepairMarkerName), ringDir, command)
	}
	if damageIdx < 0 {
		if marked {
			complete := &walRepairAlreadyCompleteError{
				Segment:       marker.Segment,
				Offset:        marker.Offset,
				AsideDir:      marker.AsideDir,
				DiscardedFile: filepath.Join(marker.AsideDir, "discarded.txt"),
			}
			if err := removeRepairMarker(dir, sys); err != nil {
				return RepairResult{}, err
			}
			return RepairResult{}, complete
		}
		return RepairResult{}, fmt.Errorf("the log in %s has no damaged entry; %w", dir, ErrWALNothingToRepair)
	}
	damaged := &infos[damageIdx]
	if req.Segment != damaged.ref.name || req.Offset != damaged.damageOffset {
		return RepairResult{}, fmt.Errorf("the first damaged entry is %s:%d, not %s:%d; nothing was changed. Run, with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d",
			damaged.ref.name, damaged.damageOffset, req.Segment, req.Offset, damaged.ref.name, damaged.damageOffset)
	}
	if marked && walSegmentPositionBefore(marker.Segment, marker.Offset, damaged.ref.name, damaged.damageOffset) {
		markerPos := fmt.Sprintf("%s:%d", marker.Segment, marker.Offset)
		currentPos := fmt.Sprintf("%s:%d", damaged.ref.name, damaged.damageOffset)
		return RepairResult{}, fmt.Errorf("an earlier -repair-log run on this log did not finish at %s, and the log now reads whole up to %s, so a file was changed by hand since. Put the files in %s back into %s, then run: hoarddb-server -repair-log %s",
			markerPos, currentPos, marker.AsideDir, dir, markerPos)
	}
	priorAside := ""
	markerPath := filepath.Join(dir, walRepairMarkerName)
	if marked && marker.AsideDir != "" {
		asideStat, statErr := os.Stat(marker.AsideDir)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return RepairResult{}, fmt.Errorf("cannot check the earlier repair aside directory %s named by the repair marker %s: it does not exist (%w). Restore that aside directory from a copy of the data directory %s, or restore the marker %s as '<segment> <offset> <aside directory>' naming where the earlier aside directory is now, then run the same command again: %s (nothing was changed)",
					marker.AsideDir, markerPath, statErr, filepath.Dir(filepath.Clean(dir)), markerPath, command)
			}
			return RepairResult{}, fmt.Errorf("cannot check the earlier repair aside directory %s named by the repair marker %s: %w. Restore the marker %s as '<segment> <offset> <aside directory>' naming the earlier aside directory beside %s, then run the same command again: %s (nothing was changed)",
				marker.AsideDir, markerPath, statErr, markerPath, filepath.Dir(filepath.Clean(dir)), command)
		}
		if !asideStat.IsDir() {
			return RepairResult{}, fmt.Errorf("cannot check the earlier repair aside directory %s named by the repair marker %s: %s is not a directory. Restore the marker %s as '<segment> <offset> <aside directory>' naming the earlier aside directory beside %s, then run the same command again: %s (nothing was changed)",
				marker.AsideDir, markerPath, marker.AsideDir, markerPath, filepath.Dir(filepath.Clean(dir)), command)
		}
		priorAside = marker.AsideDir
	}

	later, err := collectRepairLaterSegments(record.rules, keys, infos, damageIdx, priorAside)
	if err != nil {
		return RepairResult{}, adviseRepairKeys(err, command)
	}
	// The listing is walked twice and never held whole: once here to count
	// its size for the free-space check and the skip, once below to write it
	// as it is produced (BUG-1265).
	listRequest := repairListRequest{dir: dir, keys: keys, rules: record.rules, damaged: damaged, later: later, floor: floor}
	listing, err := listRepairDiscards(listRequest)
	if err != nil {
		return RepairResult{}, err
	}
	laterTotal := len(later)

	lastGood := damaged.lastGoodSeq
	highestDiscarded := lastGood
	if listing.frameCount > 0 {
		highestDiscarded = listing.highestSeq
	}
	// The skip ends above the highest whole discarded sequence or the chain
	// floor, whichever is higher, plus enough numbers to cover any frames
	// hidden in the unreadable or zeroed bytes after the last whole frame;
	// passing over unused numbers is harmless. With no entry left to read a
	// sequence from, the floor is as old as the log's last open, so what the
	// segments gone since could hold is added to it.
	minFrame := uint64(damaged.format.probeMinFrame())
	skipBase := max(highestDiscarded, floor)
	if lastGood == 0 && listing.frameCount == 0 {
		skipBase = max(skipBase, floor+goneSegmentsEntryBound(damaged.ref.index, damageIdx))
	}
	skipSpan := (uint64(listing.bytesAfterLastFrame) + minFrame - 1) / minFrame
	skipEnd := skipBase + skipSpan
	if skipEnd < skipBase {
		skipEnd = ^uint64(0)
	}
	if !found {
		return RepairResult{}, fmt.Errorf("the log in %s has no %s to record the repair's skip in; nothing was changed. Restore %s from a copy of this data directory taken while the node was stopped, then run the same command again: %s",
			dir, walIncarnationFile, filepath.Join(dir, walIncarnationFile), command)
	}
	repairedRecord := walChainRecord{links: record.links, skips: record.skips, rules: record.rules.afterRepair(damaged.ref.index, damaged.damageOffset),
		// With segment 1 gone, an open of the log this leaves empty would
		// otherwise guess its end again.
		endsAtFloor: lastGood == 0 && infos[0].ref.index > 1}
	skipStart := repairSkipStart(lastGood, infos[0].ref.index, listing, skipEnd)
	writeSkips := skipEnd > lastGood
	skipThrough := floor
	if writeSkips {
		repairedRecord.skips = mergeRepairSkip(record.skips, skipStart, skipEnd)
		if _, err := decodeSkips(encodeSkips(repairedRecord.skips)); err != nil {
			return RepairResult{}, fmt.Errorf("checking the WAL skips after the repair in %s: %w", dir, err)
		}
		skipThrough = repairedRecord.floor()
	}

	ringDir := filepath.Dir(filepath.Clean(dir))
	chainPath := filepath.Join(dir, walIncarnationFile)
	copySize, err := repairAsideCopySize(damaged.path, chainPath)
	if err != nil {
		return RepairResult{}, err
	}
	free, err := sys.statfsFree(ringDir)
	if err != nil {
		return RepairResult{}, fmt.Errorf("measuring the free space on the filesystem of %s before copying %s aside: %w", ringDir, damaged.ref.name, err)
	}
	needed := copySize + uint64(listing.listingBytes) + 1<<20
	if free < needed {
		return RepairResult{}, fmt.Errorf("-repair-log needs %d bytes free on the filesystem of %s to copy %s aside and write the list of discarded entries before it changes anything, and %d are free. Free space there and run the same command again; nothing was changed",
			needed, ringDir, damaged.ref.name, free)
	}

	asideDir, err := createRepairAsideDir(dir)
	if err != nil {
		return RepairResult{}, err
	}
	moveAside, markerAside := asideDir, asideDir
	if priorAside != "" {
		moveAside, markerAside = priorAside, priorAside
	}
	if err := copyRepairFile(damaged.path, filepath.Join(asideDir, damaged.ref.name), sys); err != nil {
		return RepairResult{}, err
	}
	if err := copyRepairFile(chainPath, filepath.Join(asideDir, walIncarnationFile), sys); err != nil {
		return RepairResult{}, err
	}
	discardPath := filepath.Join(asideDir, "discarded.txt")
	listing, err = writeRepairListing(discardPath, req.Output, sys, listRequest)
	if err != nil {
		return RepairResult{}, err
	}
	if err := writeRepairMarker(dir, req.Segment, req.Offset, markerAside); err != nil {
		return RepairResult{}, err
	}
	wrapIncomplete := func(err error) error {
		return &WALRepairIncompleteError{
			AsideDir: markerAside,
			Segment:  req.Segment,
			Offset:   req.Offset,
			Cause:    err,
		}
	}
	// The rules go with the skip: a segment cut to nothing is read as empty only
	// when the chain file says a repair emptied it.
	if writeSkips || damaged.damageOffset == 0 {
		if err := writeIncarnationChain(dir, repairedRecord); err != nil {
			return RepairResult{}, wrapIncomplete(fmt.Errorf("recording the repair's skip in %s: %w", dir, err))
		}
	}
	// The later segments are moved highest first, so a crash between renames
	// leaves the remaining segment numbers contiguous. A rerun keeps moving into
	// the first run's aside directory so the originals of every later segment
	// stay together there.
	movedNow, movedToCurrent := false, false
	for i := len(infos) - 1; i > damageIdx; i-- {
		seg := &infos[i]
		dstDir := moveAside
		if _, statErr := os.Lstat(filepath.Join(dstDir, seg.ref.name)); statErr == nil {
			dstDir = asideDir
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return RepairResult{}, wrapIncomplete(fmt.Errorf("checking the repair aside destination for WAL segment %s in %s: %w", seg.ref.name, dstDir, statErr))
		}
		dst := filepath.Join(dstDir, seg.ref.name)
		if err := sys.rename(seg.path, dst); err != nil {
			return RepairResult{}, wrapIncomplete(fmt.Errorf("moving WAL segment %s into the repair aside directory %s: %w", seg.ref.name, dstDir, err))
		}
		movedNow = true
		if dstDir == asideDir {
			movedToCurrent = true
		}
	}
	if movedNow || priorAside != "" {
		if moveAside != asideDir {
			if err := sys.syncDir(moveAside); err != nil {
				return RepairResult{}, wrapIncomplete(fmt.Errorf("syncing the repair aside directory %s after moving later segments into it: %w", moveAside, err))
			}
		}
		if movedToCurrent || moveAside == asideDir {
			if err := sys.syncDir(asideDir); err != nil {
				return RepairResult{}, wrapIncomplete(fmt.Errorf("syncing the repair aside directory %s after moving later segments into it: %w", asideDir, err))
			}
		}
		if err := sys.syncDir(dir); err != nil {
			return RepairResult{}, wrapIncomplete(fmt.Errorf("syncing the WAL directory %s after moving later segments to %s: %w", dir, moveAside, err))
		}
	}
	if err := cutWALSegmentAt(damaged.path, damaged.damageOffset, sys); err != nil {
		return RepairResult{}, wrapIncomplete(err)
	}
	if err := removeRepairMarker(dir, sys); err != nil {
		return RepairResult{}, wrapIncomplete(err)
	}
	return RepairResult{
		Segment:           damaged.ref.name,
		Offset:            damaged.damageOffset,
		LastGoodSeq:       damaged.lastGoodSeq,
		LastGoodOffset:    damaged.lastGoodOffset,
		Frames:            listing.frames,
		Runs:              listing.runs,
		DiscardedFrames:   listing.frameCount,
		FirstDiscardedSeq: listing.lowestSeq,
		LastDiscardedSeq:  listing.highestSeq,
		UnreadableBytes:   listing.unreadableBytes,
		AsideDir:          moveAside,
		DiscardedFile:     discardPath,
		SkipThrough:       skipThrough,
		LaterSegments:     laterTotal,
	}, nil
}

// collectRepairLaterSegments returns every segment after the damaged one,
// in index order: the ones still in the log directory and the ones an
// interrupted earlier run already moved into priorAside, each once by name.
func collectRepairLaterSegments(rules walHeaderRules, keys WALKeySource, infos []repairSegmentInfo, damageIdx int, priorAside string) ([]repairSegmentInfo, error) {
	seen := make(map[string]struct{}, len(infos))
	later := make([]repairSegmentInfo, 0, len(infos)-1-damageIdx)
	for i := damageIdx + 1; i < len(infos); i++ {
		seen[infos[i].ref.name] = struct{}{}
		later = append(later, infos[i])
	}
	if priorAside != "" {
		entries, err := os.ReadDir(priorAside)
		if err != nil {
			return nil, fmt.Errorf("listing the earlier repair aside directory %s: %w", priorAside, err)
		}
		damagedIndex := infos[damageIdx].ref.index
		for _, entry := range entries {
			if entry.IsDir() || !isWALSegmentFile(entry.Name()) {
				continue
			}
			index, parseErr := parseWALSegmentIndex(entry.Name())
			if parseErr != nil || index <= damagedIndex {
				continue
			}
			if _, duplicate := seen[entry.Name()]; duplicate {
				continue
			}
			ref := segmentRef{name: entry.Name(), index: index}
			laterSeg, readErr := readRepairSegmentInfo(filepath.Join(priorAside, entry.Name()), ref, keys, rules)
			if readErr != nil {
				return nil, fmt.Errorf("reading later WAL segment %s from the earlier repair aside %s: %w", entry.Name(), priorAside, readErr)
			}
			seen[entry.Name()] = struct{}{}
			later = append(later, laterSeg)
		}
	}
	sort.Slice(later, func(i, j int) bool {
		if later[i].ref.index != later[j].ref.index {
			return later[i].ref.index < later[j].ref.index
		}
		return later[i].ref.name < later[j].ref.name
	})
	return later, nil
}

// readRepairSegmentInfo checks one segment file is format 2 or 3 and readable with
// the offered keys, returning the metadata the verify walk and listing need.
func readRepairSegmentInfo(path string, ref segmentRef, keys WALKeySource, rules walHeaderRules) (repairSegmentInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return repairSegmentInfo{}, fmt.Errorf("opening WAL segment %s for repair: %w", ref.name, err)
	}
	meta, statErr := f.Stat()
	if statErr != nil {
		return repairSegmentInfo{}, errors.Join(fmt.Errorf("stat WAL segment %s for repair: %w", ref.name, statErr), f.Close())
	}
	format, formatErr := rules.readFormat(f, meta.Size(), ref)
	var headerDamaged *walHeaderDamageError
	if errors.As(formatErr, &headerDamaged) {
		if closeErr := f.Close(); closeErr != nil {
			return repairSegmentInfo{}, fmt.Errorf("closing WAL segment %s after checking its format: %w", ref.name, closeErr)
		}
		return repairSegmentInfo{ref: ref, path: path, size: meta.Size(), headerDamage: headerDamaged.refusalReason()}, nil
	}
	if closeErr := f.Close(); formatErr != nil || closeErr != nil {
		if formatErr != nil {
			return repairSegmentInfo{}, fmt.Errorf("WAL segment %s: %w", ref.name, formatErr)
		}
		return repairSegmentInfo{}, fmt.Errorf("closing WAL segment %s after checking its format: %w", ref.name, closeErr)
	}
	if meta.Size() == 0 {
		// A segment a repair of its damaged header cut to nothing: it holds no
		// entry and no header.
		return repairSegmentInfo{ref: ref, path: path}, nil
	}
	if !format.v2 {
		return repairSegmentInfo{}, fmt.Errorf("WAL segment %s uses segment format 1, which -repair-log does not repair: the ring log never wrote it, so no ring node of this release wrote it. Nothing was changed. The way back: %s",
			ref.name, keepLogAndRebuildAdvice(filepath.Dir(path)))
	}
	if format.sealed && keys == nil {
		// A plain log's header whose sealed flag changed is header damage, not
		// a missing key: its entries are framed whole as plain ones.
		mismatch, detail, mismatchErr := repairHeaderMismatch(path, meta.Size(), format)
		if mismatchErr != nil {
			return repairSegmentInfo{}, fmt.Errorf("checking the header of WAL segment %s against its entries: %w", ref.name, mismatchErr)
		}
		if mismatch {
			return repairSegmentInfo{ref: ref, path: path, size: meta.Size(), headerDamage: headerDamageReason(detail)}, nil
		}
		return repairSegmentInfo{}, fmt.Errorf("WAL segment %s is sealed and %w, so -repair-log cannot list its entries", ref.name, errRepairNoLogKeys)
	}
	return repairSegmentInfo{ref: ref, path: path, size: meta.Size(), format: format}, nil
}

// repairHeaderMismatch is headerMismatch on the segment at path.
func repairHeaderMismatch(path string, size int64, format walSegmentFormat) (bool, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, "", err
	}
	mismatch, detail, err := headerMismatch(f, size, format)
	if closeErr := f.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	return mismatch, detail, err
}

// goneSegmentsEntryBound is the most entries the segments below damagedIndex
// that are no longer in the log could have held; present is how many below it
// still are. Segments are numbered from 1 and only retention removes one. No
// file says what sequence a removed segment ended at, so this overestimates:
// every one full of the smallest entry either format writes, a plain one
// (BUG-1276). A segment number is 32 bits, so the bound stays below 2^54 and
// leaves the log's sequences room.
func goneSegmentsEntryBound(damagedIndex, present int) uint64 {
	perSegment := uint64(defaultMaxFileSize / walSegmentFormat{}.probeMinFrame())
	// The log never names a segment 0, but a file put there by hand would make
	// the count negative.
	return uint64(max(0, damagedIndex-1-present)) * perSegment
}

// repairSkipStart is the sequence the repair's skip starts after: the last good
// one. With no good entry left and segment 1 gone (lowestIndex above 1),
// retention pruned the sequences below the damage, and a skip from 0 would
// tell a lagging copy that they hold nothing (BUG-1266). The skip then starts
// just below the lowest whole discarded sequence, or covers only its end when
// there is none. The sequences between the pruned ones and that start, which
// the damage made unreadable, read as below the horizon too: the log cannot
// tell the two apart, and that answer sends a copy to a fresh copy.
func repairSkipStart(lastGood uint64, lowestIndex int, listing repairListing, skipEnd uint64) uint64 {
	if lastGood > 0 || lowestIndex <= 1 || skipEnd == 0 {
		return lastGood
	}
	if listing.frameCount > 0 {
		return listing.lowestSeq - 1
	}
	return guessedEnd(skipEnd).After
}

// mergeRepairSkip returns skips with the repair's run (skipStart, skipEnd]
// merged into every existing skip that overlaps or touches it, so the chain
// decoder's non-touching rule holds before the chain is written and a repair
// following an earlier FastForward leaves one run rather than an unreadable
// chain.
func mergeRepairSkip(skips []WALSkip, skipStart, skipEnd uint64) []WALSkip {
	merged := WALSkip{After: skipStart, Through: skipEnd}
	out := make([]WALSkip, 0, len(skips)+1)
	inserted := false
	for _, skip := range skips {
		if skip.After <= skipEnd && skip.Through >= skipStart {
			if skip.After < merged.After {
				merged.After = skip.After
			}
			if skip.Through > merged.Through {
				merged.Through = skip.Through
			}
			continue
		}
		if !inserted && skip.After > skipEnd {
			out = append(out, merged)
			inserted = true
		}
		out = append(out, skip)
	}
	if !inserted {
		out = append(out, merged)
	}
	return out
}

// listRepairSegments lists the log's segments, lowers rules to their headers
// (walHeaderRules.lowerToHeaders) and checks each segment is format 2 or 3
// and readable with the offered keys, before any damage check can refuse or
// cut anything. Segment numbers need not be contiguous.
func listRepairSegments(dir string, keys WALKeySource, rules *walHeaderRules) ([]repairSegmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("listing the WAL directory %s: %w", dir, err)
	}
	var refs []segmentRef
	for _, entry := range entries {
		if entry.IsDir() || !isWALSegmentFile(entry.Name()) {
			continue
		}
		idx, err := parseWALSegmentIndex(entry.Name())
		if err != nil {
			continue
		}
		refs = append(refs, segmentRef{name: entry.Name(), index: idx})
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].index < refs[j].index })

	if err := rules.lowerToHeaders(dir, refs); err != nil {
		return nil, err
	}
	infos := make([]repairSegmentInfo, 0, len(refs))
	for _, ref := range refs {
		seg, err := readRepairSegmentInfo(filepath.Join(dir, ref.name), ref, keys, *rules)
		if err != nil {
			return nil, err
		}
		infos = append(infos, seg)
	}
	return infos, nil
}

// repairLog is the log in dir as the repair's scans need it: not open, with
// its keys and header rules.
func repairLog(dir string, keys WALKeySource, rules walHeaderRules) *WAL {
	w := &WAL{dir: dir, keys: keys}
	w.headerRules.Store(&rules)
	return w
}

// verifyRepairSegments walks every segment with the scan's rules and the
// bounded probe, returning the index of the segment holding the first damage,
// or -1 for a clean log (including a torn tail the open cuts itself).
func verifyRepairSegments(w *WAL, infos []repairSegmentInfo, floor uint64) (int, error) {
	var prevSeq uint64
	for i := range infos {
		seg := &infos[i]
		seg.prevSeq = prevSeq
		if seg.headerDamage != "" {
			seg.lastGoodSeq, seg.lastGoodOffset, seg.damageOffset = prevSeq, -1, 0
			return i, nil
		}
		f, err := os.Open(seg.path)
		if err != nil {
			return -1, fmt.Errorf("opening WAL segment %s for repair: %w", seg.ref.name, err)
		}
		scanned, scanErr := w.scanSegmentFile(f, seg.size, seg.ref.index, prevSeq)
		if scanErr != nil {
			return -1, errors.Join(fmt.Errorf("verifying WAL segment %s: %w", seg.ref.name, scanErr), f.Close())
		}
		extentBytes, extentErr := nonZeroExtentFrom(f, scanned.validEnd, seg.size)
		if extentErr != nil {
			return -1, errors.Join(fmt.Errorf("measuring the bytes after the entries of WAL segment %s: %w", seg.ref.name, extentErr), f.Close())
		}
		seg.scanned = scanned
		seg.extentEnd = scanned.validEnd + extentBytes
		lastGoodSeq, lastGoodOffset := scanned.lastSeq, scanned.lastOffset
		if scanned.entryCount == 0 {
			lastGoodSeq, lastGoodOffset = prevSeq, -1
		}
		seg.lastGoodSeq, seg.lastGoodOffset = lastGoodSeq, lastGoodOffset

		if seg.format.v2 && scanned.entryCount == 0 && scanned.validEnd == seg.format.entryStart() && scanned.validEnd < seg.size {
			mismatch, detail, mismatchErr := headerMismatch(f, seg.size, seg.format)
			if mismatchErr != nil {
				return -1, errors.Join(fmt.Errorf("checking the header of WAL segment %s against its entries: %w", seg.ref.name, mismatchErr), f.Close())
			}
			if mismatch {
				if closeErr := f.Close(); closeErr != nil {
					return -1, fmt.Errorf("closing WAL segment %s after verifying it: %w", seg.ref.name, closeErr)
				}
				seg.headerDamage, seg.damageOffset = headerDamageReason(detail), 0
				seg.scanned, seg.extentEnd = walScanResult{}, 0
				return i, nil
			}
		}

		var probed walProbeResult
		if extentBytes > 0 {
			var probeErr error
			probed, probeErr = probeDamagedMiddle(walProbeRequest{
				file: f, name: seg.ref.name, size: seg.size, format: seg.format,
				stop: scanned.validEnd, extentEnd: seg.extentEnd,
				lastGood: lastGoodSeq, chainFloor: floor,
			})
			if probeErr != nil {
				return -1, errors.Join(fmt.Errorf("probing WAL segment %s after damage at offset %d: %w", seg.ref.name, scanned.validEnd, probeErr), f.Close())
			}
			seg.probe = probed
		}
		if closeErr := f.Close(); closeErr != nil {
			return -1, fmt.Errorf("closing WAL segment %s after verifying it: %w", seg.ref.name, closeErr)
		}
		damaged, _ := walSegmentDamage(walSegmentDamageRequest{
			scanned: scanned, size: seg.size, extentBytes: extentBytes,
			probe: probed, newest: i == len(infos)-1, repair: true,
		})
		if damaged {
			seg.damageOffset = scanned.validEnd
			return i, nil
		}
		if scanned.entryCount > 0 {
			prevSeq = scanned.lastSeq
		}
	}
	return -1, nil
}

// repairResultCap is how many frames and how many runs a RepairResult keeps:
// discarded.txt lists every one, and a repair that discards millions of
// entries must not hold them all in memory (BUG-1265).
const repairResultCap = 1000

// repairListing is the ordered listing of the discarded part of the log. Each
// line goes to sink as it is produced (nil only counts it); a sink error is
// kept in err and stops nothing until the walk returns it.
type repairListing struct {
	sink func(line string) error
	err  error
	// listingBytes is the size of the listing as written, newlines included.
	listingBytes int64
	frames       []RepairFrame
	runs         []RepairRun
	frameCount   int
	// lowestSeq and highestSeq are the lowest and highest sequence among the
	// whole frames listed.
	lowestSeq       uint64
	highestSeq      uint64
	unreadableBytes int64
	// bytesAfterLastFrame is every byte of the unreadable and zeroed runs
	// listed since the last whole frame (or all listed runs when there is
	// none), never a file header, plus what headerDamagedListEnd counts as
	// lost: the U of the repair's skip end.
	bytesAfterLastFrame int64
}

// repairListRequest is what listRepairDiscards needs: the log, its keys, the
// damaged segment, the segments after it, the chain floor and the sink each
// listing line goes to (nil counts only).
type repairListRequest struct {
	dir     string
	keys    WALKeySource
	rules   walHeaderRules
	damaged *repairSegmentInfo
	later   []repairSegmentInfo
	floor   uint64
	sink    func(line string) error
}

// listRepairDiscards lists every frame and unreadable run from the first
// damage through every later segment, each once. Frames are decoded with the
// segment's format and the log's keys; values are never read into the listing.
func listRepairDiscards(req repairListRequest) (repairListing, error) {
	listing, err := listRepairDiscardsTo(req)
	if err != nil {
		return repairListing{}, err
	}
	if listing.err != nil {
		return repairListing{}, fmt.Errorf("writing the list of discarded entries: %w", listing.err)
	}
	return listing, nil
}

// listRepairDiscardsTo is listRepairDiscards before the sink's error is
// checked.
func listRepairDiscardsTo(req repairListRequest) (repairListing, error) {
	dir, keys, damaged, later, floor := req.dir, req.keys, req.damaged, req.later, req.floor
	listing := repairListing{sink: req.sink}
	prevSeq := damaged.lastGoodSeq
	if len(damaged.probe.frames) > 0 {
		prevSeq = max(prevSeq, damaged.probe.lastSeq)
	}

	f, err := os.Open(damaged.path)
	if err != nil {
		return repairListing{}, fmt.Errorf("opening WAL segment %s to list its discards: %w", damaged.ref.name, err)
	}
	if damaged.headerDamage != "" {
		listEnd, lost, err := headerDamagedListEnd(f, damaged.size, len(later) > 0)
		if err != nil {
			return repairListing{}, errors.Join(fmt.Errorf("measuring WAL segment %s to list its discards: %w", damaged.ref.name, err), f.Close())
		}
		if listEnd > 0 {
			listing.addRun(RepairRun{Segment: damaged.ref.name, Start: 0, End: listEnd - 1, HeaderDamaged: true})
		}
		listing.bytesAfterLastFrame += lost
		if closeErr := f.Close(); closeErr != nil {
			return repairListing{}, fmt.Errorf("closing WAL segment %s after listing its discards: %w", damaged.ref.name, closeErr)
		}
		return listLaterRepairDiscards(listLaterRequest{dir: dir, keys: keys, rules: req.rules, later: later, floor: floor, prevSeq: prevSeq, listing: listing})
	}
	decoder, err := newRepairFrameDecoder(dir, damaged.format, keys, damaged.ref.index)
	if err != nil {
		return repairListing{}, errors.Join(fmt.Errorf("WAL segment %s: %w", damaged.ref.name, err), f.Close())
	}
	damagedListEnd := damaged.extentEnd
	if len(later) > 0 {
		damagedListEnd = damaged.size
	}
	if err := listDiscardTail(listDiscardTailRequest{
		file: f, name: damaged.ref.name, size: damaged.size, format: damaged.format,
		decoder: decoder, start: damaged.damageOffset, extentEnd: damaged.extentEnd,
		listEnd: damagedListEnd, frames: damaged.probe.frames, damagedEntry: true,
		listing: &listing,
	}); err != nil {
		return repairListing{}, errors.Join(err, f.Close())
	}
	if listing.highestSeq > prevSeq {
		prevSeq = listing.highestSeq
	}
	if closeErr := f.Close(); closeErr != nil {
		return repairListing{}, fmt.Errorf("closing WAL segment %s after listing its discards: %w", damaged.ref.name, closeErr)
	}
	return listLaterRepairDiscards(listLaterRequest{dir: dir, keys: keys, rules: req.rules, later: later, floor: floor, prevSeq: prevSeq, listing: listing})
}

// headerDamagedListEnd is where the listing of a segment with a damaged header
// ends: its last non-zero byte, or its end when segments follow it (below the
// newest, zeros are discarded bytes too, and so they are in a file of nothing
// else). lost is how many bytes of entries the file no longer shows: a file
// shorter than a header, or one of zeros, says nothing about what it held, so
// the repair's skip must cover a whole segment or it would give those
// sequences again.
func headerDamagedListEnd(f *os.File, size int64, below bool) (listEnd, lost int64, err error) {
	extent, err := nonZeroExtentFrom(f, 0, size)
	if err != nil {
		return 0, 0, err
	}
	if extent == 0 || size < WALSegmentHeaderLen {
		return size, max(0, defaultMaxFileSize-size), nil
	}
	if below {
		return size, 0, nil
	}
	return extent, 0, nil
}

// listLaterRequest is what listLaterRepairDiscards needs: the log, the later
// segments, the chain floor, the highest sequence listed so far and the
// listing to add to.
type listLaterRequest struct {
	dir     string
	keys    WALKeySource
	rules   walHeaderRules
	later   []repairSegmentInfo
	floor   uint64
	prevSeq uint64
	listing repairListing
}

// listLaterRepairDiscards lists every frame and unreadable run of the segments
// after the damaged one, adding them to listing. prevSeq is the highest
// sequence listed so far.
func listLaterRepairDiscards(req listLaterRequest) (repairListing, error) {
	dir, keys, later, floor, prevSeq, listing := req.dir, req.keys, req.later, req.floor, req.prevSeq, req.listing
	w := repairLog(dir, keys, req.rules)
	for j := range later {
		seg := &later[j]
		f, err := os.Open(seg.path)
		if err != nil {
			return repairListing{}, fmt.Errorf("opening WAL segment %s to list its discards: %w", seg.ref.name, err)
		}
		if seg.headerDamage != "" {
			listEnd, lost, err := headerDamagedListEnd(f, seg.size, j != len(later)-1)
			if err != nil {
				return repairListing{}, errors.Join(fmt.Errorf("measuring WAL segment %s to list its discards: %w", seg.ref.name, err), f.Close())
			}
			if listEnd > 0 {
				listing.addRun(RepairRun{Segment: seg.ref.name, Start: 0, End: listEnd - 1, HeaderDamaged: true})
			}
			listing.bytesAfterLastFrame += lost
			if closeErr := f.Close(); closeErr != nil {
				return repairListing{}, fmt.Errorf("closing WAL segment %s after listing its discards: %w", seg.ref.name, closeErr)
			}
			continue
		}
		decoder, err := newRepairFrameDecoder(dir, seg.format, keys, seg.ref.index)
		if err != nil {
			return repairListing{}, errors.Join(fmt.Errorf("WAL segment %s: %w", seg.ref.name, err), f.Close())
		}
		scanned, scanErr := w.scanSegmentFile(f, seg.size, seg.ref.index, prevSeq)
		if scanErr != nil {
			return repairListing{}, errors.Join(fmt.Errorf("reading WAL segment %s for the discarded list: %w", seg.ref.name, scanErr), f.Close())
		}
		extentBytes, extentErr := nonZeroExtentFrom(f, scanned.validEnd, seg.size)
		if extentErr != nil {
			return repairListing{}, errors.Join(fmt.Errorf("measuring the bytes after the entries of WAL segment %s for the discarded list: %w", seg.ref.name, extentErr), f.Close())
		}
		extentEnd := scanned.validEnd + extentBytes
		start := seg.format.entryStart()
		current := start
		for current < scanned.validEnd {
			frame, frameErr := decoder.frameAt(f, seg.ref.name, current, seg.size)
			if frameErr != nil {
				return repairListing{}, errors.Join(fmt.Errorf("reading WAL segment %s at offset %d for the discarded list: %w", seg.ref.name, current, frameErr), f.Close())
			}
			listing.addFrame(frame)
			prevSeq = max(prevSeq, frame.Seq)
			current = frame.Offset + frame.Size
		}
		if scanned.validEnd < seg.size {
			var frames []walProbeFrame
			if extentBytes > 0 {
				probed, probeErr := probeDamagedMiddle(walProbeRequest{
					file: f, name: seg.ref.name, size: seg.size, format: seg.format,
					stop: scanned.validEnd, extentEnd: extentEnd,
					lastGood: prevSeq, chainFloor: floor,
					unverifiedBefore: listing.bytesAfterLastFrame,
				})
				if probeErr != nil {
					return repairListing{}, errors.Join(fmt.Errorf("probing WAL segment %s after damage at offset %d for the discarded list: %w", seg.ref.name, scanned.validEnd, probeErr), f.Close())
				}
				frames = probed.frames
			}
			listEnd := extentEnd
			if j != len(later)-1 {
				listEnd = seg.size
			}
			if err := listDiscardTail(listDiscardTailRequest{
				file: f, name: seg.ref.name, size: seg.size, format: seg.format,
				decoder: decoder, start: scanned.validEnd, extentEnd: extentEnd,
				listEnd: listEnd, frames: frames, listing: &listing,
			}); err != nil {
				return repairListing{}, errors.Join(err, f.Close())
			}
			for _, frame := range frames {
				prevSeq = max(prevSeq, frame.seq)
			}
		}
		if closeErr := f.Close(); closeErr != nil {
			return repairListing{}, fmt.Errorf("closing WAL segment %s after listing its discards: %w", seg.ref.name, closeErr)
		}
	}
	return listing, nil
}

// listDiscardTailRequest is one segment's discarded-range listing request:
// the open file, its identity and decoder, the byte range to list and the
// listing the frames and runs are added to.
type listDiscardTailRequest struct {
	file         *os.File
	name         string
	size         int64
	format       walSegmentFormat
	decoder      *repairFrameDecoder
	start        int64
	extentEnd    int64
	listEnd      int64
	frames       []walProbeFrame
	damagedEntry bool
	listing      *repairListing
}

// listDiscardTail lists one segment's discarded region from start through
// extentEnd: each whole frame the probe found, and each unreadable run between
// them. A segment below the newest also lists the bytes from extentEnd to
// listEnd as one zeroed run; a newest segment passes listEnd == extentEnd so
// its trailing zeros are left out. When damagedEntry is true the run at start
// carries the damaged-entry note.
func listDiscardTail(req listDiscardTailRequest) error {
	current := req.start
	for _, probed := range req.frames {
		if probed.offset > current {
			req.listing.addRun(RepairRun{Segment: req.name, Start: current, End: probed.offset - 1, DamagedEntry: req.damagedEntry && current == req.start})
		}
		frame, err := req.decoder.frameAt(req.file, req.name, probed.offset, req.size)
		if err != nil {
			return fmt.Errorf("reading WAL segment %s at offset %d for the discarded list: %w", req.name, probed.offset, err)
		}
		req.listing.addFrame(frame)
		current = frame.Offset + frame.Size
	}
	if current < req.extentEnd {
		req.listing.addRun(RepairRun{Segment: req.name, Start: current, End: req.extentEnd - 1, DamagedEntry: req.damagedEntry && current == req.start})
	}
	if req.listEnd > req.extentEnd {
		req.listing.addRun(RepairRun{Segment: req.name, Start: req.extentEnd, End: req.listEnd - 1, Zeroed: true})
	}
	return nil
}

func (l *repairListing) addFrame(frame RepairFrame) {
	if len(l.frames) < repairResultCap {
		l.frames = append(l.frames, frame)
	}
	if l.frameCount == 0 || frame.Seq < l.lowestSeq {
		l.lowestSeq = frame.Seq
	}
	l.frameCount++
	if frame.Seq > l.highestSeq {
		l.highestSeq = frame.Seq
	}
	l.bytesAfterLastFrame = 0
	l.emit(frameLine(frame))
}

func (l *repairListing) addRun(run RepairRun) {
	if len(l.runs) < repairResultCap {
		l.runs = append(l.runs, run)
	}
	size := run.End - run.Start + 1
	l.unreadableBytes += size
	l.bytesAfterLastFrame += size
	l.emit(runLine(run))
}

// emit counts one listing line and hands it to the sink.
func (l *repairListing) emit(line string) {
	l.listingBytes += int64(len(line)) + 1
	if l.sink != nil && l.err == nil {
		l.err = l.sink(line)
	}
}

func frameLine(frame RepairFrame) string {
	var keyField string
	if frame.PositionKey {
		keyField = fmt.Sprintf("slot %d database %d position %d:%d", frame.Slot, frame.Database, frame.Position.Epoch, frame.Position.Seq)
	} else if frame.Sealed {
		keyField = fmt.Sprintf("key %d bytes", len(frame.Key))
	} else {
		keyField = "key " + hex.EncodeToString(frame.Key)
	}
	return fmt.Sprintf("discard sequence %d: %s offset %d, %d bytes, op %s, %s",
		frame.Seq, frame.Segment, frame.Offset, frame.Size, repairOpName(frame.Op, frame.PositionKey), keyField)
}

func runLine(run RepairRun) string {
	if run.Zeroed {
		return fmt.Sprintf("discard zeroed bytes: %s offsets %d to %d (%d bytes; they read back as zeros where entries had been written)",
			run.Segment, run.Start, run.End, run.End-run.Start+1)
	}
	suffix := ""
	switch {
	case run.HeaderDamaged:
		suffix = "; the damaged segment header and every entry after it"
	case run.DamagedEntry:
		suffix = "; the damaged entry"
	}
	return fmt.Sprintf("discard unreadable bytes: %s offsets %d to %d (%d bytes%s)",
		run.Segment, run.Start, run.End, run.End-run.Start+1, suffix)
}

// repairOpName names the entry's op. A ring entry keyed by a position carries
// a cluster operation class (1 insert, 2 update, 4 delete and so on); a legacy
// storage entry carries the storage op constants.
func repairOpName(op byte, positionKey bool) string {
	if positionKey {
		switch op {
		case 1:
			return "insert"
		case 2:
			return "update"
		case 3:
			return "upsert"
		case 4:
			return "delete"
		case 5:
			return "store_verb"
		case 6:
			return "claim"
		case 7:
			return "ack"
		case 8:
			return "release"
		case 9:
			return "extend"
		}
		return fmt.Sprintf("0x%02x", op)
	}
	switch op {
	case OpInsert:
		return "insert"
	case OpDelete:
		return "delete"
	case OpUpdate:
		return "update"
	}
	return fmt.Sprintf("0x%02x", op)
}

// repairFrameDecoder decodes one segment's whole frames for the discarded
// listing, including sealed bodies with the log's keys. walDir is the log
// directory a refusal says to keep.
type repairFrameDecoder struct {
	walDir string
	format walSegmentFormat
	aead   cipher.AEAD
}

func newRepairFrameDecoder(walDir string, format walSegmentFormat, keys WALKeySource, segIdx int) (*repairFrameDecoder, error) {
	decoder := &repairFrameDecoder{walDir: walDir, format: format}
	if format.sealed {
		if keys == nil {
			return nil, fmt.Errorf("segment is sealed and no log keys were given")
		}
		aead, err := walEntryAEAD(keys, format.epochID, segIdx)
		if err != nil {
			return nil, err
		}
		decoder.aead = aead
	}
	return decoder, nil
}

func (d *repairFrameDecoder) frameAt(f *os.File, name string, offset, size int64) (RepairFrame, error) {
	framingLen := d.format.framingLen()
	if offset < 0 || offset+framingLen > size {
		return RepairFrame{}, fmt.Errorf("frame at offset %d runs past the %d-byte segment", offset, size)
	}
	framing := make([]byte, framingLen)
	if _, err := f.ReadAt(framing, offset); err != nil {
		return RepairFrame{}, err
	}
	word := binary.BigEndian.Uint64(framing[:8])
	checksum := uint32(word >> 32)

	var entry WALEntry
	var frameSize int64
	if d.format.sealed {
		onDiskLen := int64(uint32(word))
		if onDiskLen < walSealedMinOnDisk || onDiskLen > int64(walSealedMaxOnDisk) || offset+framingLen+onDiskLen > size {
			return RepairFrame{}, fmt.Errorf("sealed frame at offset %d has an implausible length %d", offset, onDiskLen)
		}
		seq := binary.BigEndian.Uint64(framing[8:16])
		onDisk := make([]byte, onDiskLen)
		if _, err := f.ReadAt(onDisk, offset+framingLen); err != nil {
			return RepairFrame{}, err
		}
		if d.format.checksum(framing[8:16], onDisk) != checksum {
			return RepairFrame{}, fmt.Errorf("sealed frame at offset %d failed its checksum", offset)
		}
		// The checksum held, so this frame was written whole: the same
		// refusals as the reader and the open, which name the keystore or
		// build that wrote it and the rebuild, never a repair of it.
		body, err := d.aead.Open(nil, onDisk[:walNonceLen], onDisk[walNonceLen:], walEntryAAD(d.format.header, seq, offset))
		if err != nil {
			return RepairFrame{}, undecryptableEntry(d.walDir, name, offset, seq, d.format.epochID, err)
		}
		entry, err = parseWALEntry(body, seq)
		if err != nil {
			return RepairFrame{}, unparsableEntry(d.walDir, name, offset, seq, err)
		}
		frameSize = framingLen + onDiskLen
	} else {
		bodyLen, checksum, _ := decodeWALHeader(word)
		if bodyLen < walMinEntrySize || bodyLen > walMaxEntrySize || offset+8+int64(bodyLen) > size {
			return RepairFrame{}, fmt.Errorf("plain frame at offset %d has an implausible length %d", offset, bodyLen)
		}
		body := make([]byte, bodyLen)
		if _, err := f.ReadAt(body, offset+8); err != nil {
			return RepairFrame{}, err
		}
		if d.format.checksumVerified(checksum) && d.format.checksum(nil, body) != checksum {
			return RepairFrame{}, fmt.Errorf("plain frame at offset %d failed its checksum", offset)
		}
		seq := binary.BigEndian.Uint64(body[:8])
		var err error
		entry, err = parseWALEntry(body[8:], seq)
		if err != nil {
			// An unchecksummed v1 frame keeps its old text, as in the reader.
			if d.format.checksumVerified(checksum) {
				return RepairFrame{}, unparsableEntry(d.walDir, name, offset, seq, err)
			}
			return RepairFrame{}, fmt.Errorf("parsing plain frame at offset %d: %w", offset, err)
		}
		frameSize = 8 + int64(bodyLen)
	}

	frame := RepairFrame{
		Segment: name,
		Offset:  offset,
		Size:    frameSize,
		Seq:     entry.Seq,
		Op:      entry.Op,
		Key:     entry.Key,
		Sealed:  d.format.sealed,
	}
	if len(entry.Key) == PositionKeyLen {
		slot, database, pos, err := DecodePositionKey(entry.Key)
		if err != nil {
			return RepairFrame{}, fmt.Errorf("decoding position key at offset %d: %w", offset, err)
		}
		frame.PositionKey, frame.Slot, frame.Database, frame.Position = true, slot, database, pos
	}
	return frame, nil
}

// createRepairAsideDir creates a fresh wal-repair-<UTC> directory beside the
// WAL directory, mode 0700, and never reuses an existing one.
func createRepairAsideDir(walDir string) (string, error) {
	// Absolute, because the marker records it: a rerun from another working
	// directory must find the same aside (BUG-1265).
	absWALDir, err := filepath.Abs(walDir)
	if err != nil {
		return "", fmt.Errorf("resolving the WAL directory %s to an absolute path: %w", walDir, err)
	}
	ringDir := filepath.Dir(absWALDir)
	base := "wal-repair-" + walRepairNow().UTC().Format("20060102T150405Z")
	for n := 1; ; n++ {
		name := base
		if n > 1 {
			name = fmt.Sprintf("%s-%d", base, n)
		}
		path := filepath.Join(ringDir, name)
		if err := os.Mkdir(path, 0o700); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return "", fmt.Errorf("creating the repair aside directory %s: %w", path, err)
		}
		if err := os.Chmod(path, 0o700); err != nil {
			return "", fmt.Errorf("setting mode 0700 on the repair aside directory %s: %w", path, err)
		}
		if err := syncDirectory(ringDir); err != nil {
			return "", fmt.Errorf("making the repair aside directory %s durable: %w", path, err)
		}
		return path, nil
	}
}

// repairAsideCopySize is the bytes the aside copy of the damaged segment and
// the incarnation chain takes, measured before anything is created.
func repairAsideCopySize(segmentPath, chainPath string) (uint64, error) {
	segmentInfo, err := os.Stat(segmentPath)
	if err != nil {
		return 0, fmt.Errorf("measuring WAL segment %s before copying it aside: %w", segmentPath, err)
	}
	chainInfo, err := os.Stat(chainPath)
	if err != nil {
		return 0, fmt.Errorf("measuring %s before copying it aside: %w", chainPath, err)
	}
	return uint64(segmentInfo.Size()) + uint64(chainInfo.Size()), nil
}

// copyRepairFile copies srcPath to a new dstPath byte for byte, mode 0600,
// and syncs the copy and its directory through sys. The original is only read.
func copyRepairFile(srcPath, dstPath string, sys walSyscalls) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("opening %s to copy it aside: %w", srcPath, err)
	}
	dst, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.Join(fmt.Errorf("creating the aside copy %s: %w", dstPath, err), src.Close())
	}
	if err := dst.Chmod(0o600); err != nil {
		return errors.Join(fmt.Errorf("setting mode 0600 on the aside copy %s: %w", dstPath, err), dst.Close(), src.Close())
	}
	if _, err := io.Copy(dst, src); err != nil {
		return errors.Join(fmt.Errorf("copying %s to %s: %w", srcPath, dstPath, err), dst.Close(), src.Close())
	}
	if err := sys.fsync(dst); err != nil {
		return errors.Join(fmt.Errorf("syncing the aside copy %s: %w", dstPath, err), dst.Close(), src.Close())
	}
	if err := dst.Close(); err != nil {
		return errors.Join(fmt.Errorf("closing the aside copy %s: %w", dstPath, err), src.Close())
	}
	if err := src.Close(); err != nil {
		return fmt.Errorf("closing %s after copying it aside: %w", srcPath, err)
	}
	if err := sys.syncDir(filepath.Dir(dstPath)); err != nil {
		return fmt.Errorf("making the aside copy %s durable: %w", dstPath, err)
	}
	return nil
}

// writeRepairListing walks the listing again and writes it line by line to a
// new discarded.txt at path, and to out when it is not nil, through one
// bounded buffer; the file is synced with its directory before it returns.
func writeRepairListing(path string, out io.Writer, sys walSyscalls, req repairListRequest) (repairListing, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return repairListing{}, fmt.Errorf("creating %s: %w", path, err)
	}
	if err := file.Chmod(0o600); err != nil {
		return repairListing{}, errors.Join(fmt.Errorf("setting mode 0600 on %s: %w", path, err), file.Close())
	}
	var dst io.Writer = file
	if out != nil {
		dst = io.MultiWriter(file, out)
	}
	buffered := bufio.NewWriterSize(dst, 32<<10)
	req.sink = func(line string) error {
		if _, err := buffered.WriteString(line); err != nil {
			return err
		}
		return buffered.WriteByte('\n')
	}
	listing, err := listRepairDiscards(req)
	if err == nil {
		err = buffered.Flush()
	}
	if err != nil {
		return repairListing{}, errors.Join(fmt.Errorf("writing %s: %w", path, err), file.Close())
	}
	if err := sys.fsync(file); err != nil {
		return repairListing{}, errors.Join(fmt.Errorf("syncing %s: %w", path, err), file.Close())
	}
	if err := file.Close(); err != nil {
		return repairListing{}, fmt.Errorf("closing %s: %w", path, err)
	}
	if err := sys.syncDir(filepath.Dir(path)); err != nil {
		return repairListing{}, fmt.Errorf("making %s durable: %w", path, err)
	}
	return listing, nil
}

func cutWALSegmentAt(path string, offset int64, sys walSyscalls) error {
	name := filepath.Base(path)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("opening WAL segment %s to cut it at offset %d: %w", name, offset, err)
	}
	if err := sys.ftruncate(file, offset); err != nil {
		return errors.Join(fmt.Errorf("cutting WAL segment %s at offset %d: %w", name, offset, err), file.Close())
	}
	if err := sys.fsync(file); err != nil {
		return errors.Join(fmt.Errorf("syncing WAL segment %s after cutting it at offset %d: %w", name, offset, err), file.Close())
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("closing WAL segment %s after cutting it at offset %d: %w", name, offset, err)
	}
	return nil
}
