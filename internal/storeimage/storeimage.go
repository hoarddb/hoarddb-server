// Package storeimage builds the images of a store directory the vouched cut's tests open:
// what a power cut can leave, assembled from copies of the files taken at named instants
// (store-vouched-cut-build.md §2). Test use only; no production code imports it.
//
// There is deliberately no function that writes a marker from a version: the marker's bytes
// in an image are the real file's, copied at the instant named, never synthesised from a
// remembered version, and the package's shape is what enforces it.
package storeimage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Capture is the bytes of every regular file of one directory, by file name, as of the
// instant Take ran.
type Capture map[string][]byte

// takeAttempts bounds the repeats of a whole copy. A table removed by a compaction that finishes
// during the copy is gone for good, so the copy is listed again; a directory whose files keep
// vanishing is not imaged at all rather than imaged torn.
const takeAttempts = 8

// readFile reads one file of the directory being copied. The tests replace it to make a listed
// file vanish between the listing and its read, which is a race against a compaction otherwise.
var readFile = os.ReadFile

// Take copies every regular file of dir now; the sync marker VOUCHED is included when present.
// The MANIFEST, when present, is copied first: a table is created and synced before the
// MANIFEST names it, so every table the copied MANIFEST names is on disk when the directory
// is listed.
//
// The copy is repeated when a file it listed vanishes before its read, and a memtable log is the
// only file an image may hold without: the flush that removed it wrote its table first, so the
// image is still a state a power cut leaves. Every other file a store directory holds (a table, a
// value log, the MANIFEST) is part of the state the copied MANIFEST describes, and an image
// without it is torn: the store refuses that image at the reopen, with a failure about the image
// and not about the store. When the directory never settles, Take returns an error naming the
// file, rather than a copy a caller only finds out about at the reopen.
func Take(dir string) (Capture, error) {
	for attempt := 1; ; attempt++ {
		capture, vanished, err := takeOnce(dir)
		if err != nil {
			return nil, err
		}
		if vanished == "" {
			return capture, nil
		}
		if attempt == takeAttempts {
			return nil, fmt.Errorf("taking an image of %s: %s vanished between the listing and its read on all %d attempts, so the copy never settled into a consistent image: a compaction is rewriting the directory while it is copied. Copy a store that is not being written, or close it first: %w", dir, vanished, takeAttempts, os.ErrNotExist)
		}
		// The compaction that removed the file is expected to finish and leave the directory alone;
		// a repeat at once only races it again.
		time.Sleep(time.Duration(attempt) * time.Millisecond)
	}
}

// takeOnce copies dir once. vanished is the first name the copy read as removed after the listing
// named it that a power cut does not explain: any file but a memtable log. A memtable log removed
// by a finished flush is passed over and leaves vanished empty, so a pass is settled only when
// every name that vanished was such a log; a table, value log or MANIFEST that vanished after one
// is still reported.
func takeOnce(dir string) (capture Capture, vanished string, err error) {
	capture = Capture{}
	read := func(name string) error {
		content, err := readFile(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			if vanished == "" && !isMemtableLog(name) {
				vanished = name
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("copying %s of %s into an image: %w", name, dir, err)
		}
		capture[name] = content
		return nil
	}
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST")); err == nil {
		if err := read("MANIFEST"); err != nil {
			return nil, "", err
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", fmt.Errorf("listing %s for an image: %w", dir, err)
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || entry.Name() == "MANIFEST" || entry.Name() == "LOCK" {
			continue
		}
		if err := read(entry.Name()); err != nil {
			return nil, "", err
		}
	}
	return capture, vanished, nil
}

// isMemtableLog reports whether name is a memtable log, the one file whose removal leaves an
// image a power cut still explains.
func isMemtableLog(name string) bool { return filepath.Ext(name) == ".mem" }

// Only returns the files of c whose names keep accepts.
func (c Capture) Only(keep func(name string) bool) Capture {
	kept := Capture{}
	for name, content := range c {
		if keep(name) {
			kept[name] = content
		}
	}
	return kept
}

// Write writes the files of every capture into dst, which it creates; a later capture's file
// replaces an earlier one's of the same name. dst must not exist or must be empty.
func Write(dst string, files ...Capture) error {
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return fmt.Errorf("creating the image directory %s: %w", dst, err)
	}
	merged := Capture{}
	for _, capture := range files {
		for name, content := range capture {
			merged[name] = content
		}
	}
	for name, content := range merged {
		if err := os.WriteFile(filepath.Join(dst, name), content, 0o600); err != nil {
			return fmt.Errorf("writing %s of the image %s: %w", name, dst, err)
		}
	}
	return nil
}
