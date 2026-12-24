package storeimage

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// writeStoreFiles lays out the files of a store directory an image copies: the MANIFEST, a table,
// a value log and the memtable log.
func writeStoreFiles(t *testing.T) string {
	t.Helper()
	return writeFiles(t, "000002.mem")
}

// writeFiles lays out the files of a store directory whose memtable log is named memtableLog. A name
// that sorts before the table's makes the copy read the log first, the order in which a vanished log
// can mask a table that vanished in the same pass.
func writeFiles(t *testing.T, memtableLog string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"MANIFEST":    "the MANIFEST names 000001.sst",
		"000001.sst":  "a table",
		"000001.vlog": "a value log",
		memtableLog:   "the memtable log",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("writing %s of the test store: %v", name, err)
		}
	}
	return dir
}

// vanish makes name read as removed from the store for the first reads it sees, and readable
// afterwards; a negative reads makes it removed for good. It stands in for a compaction or a
// finished flush that removes a listed file before the copy reads it, which is otherwise a race.
func vanish(t *testing.T, name string, reads int) {
	t.Helper()
	vanishNames(t, map[string]int{name: reads})
}

// vanishNames makes each named file read as removed for the first reads the copy sees of it; a
// negative count makes it removed for good. It stands in for a compaction or a finished flush that
// removes listed files before the copy reads them.
func vanishNames(t *testing.T, schedule map[string]int) {
	t.Helper()
	realRead := readFile
	seen := map[string]int{}
	readFile = func(path string) ([]byte, error) {
		name := filepath.Base(path)
		reads, watched := schedule[name]
		if watched {
			seen[name]++
			if reads < 0 || seen[name] <= reads {
				return nil, os.ErrNotExist
			}
		}
		return realRead(path)
	}
	t.Cleanup(func() { readFile = realRead })
}

// TestTakeRetriesWhenATableVanishesWhileCopying is BUG-0880: a table removed between the listing
// and its read makes the copy torn, because the MANIFEST copied first still names it, and the
// store rightly refuses such an image. Take repeats the whole copy instead of passing the table
// over, so the image it returns holds every table the MANIFEST it copied names.
func TestTakeRetriesWhenATableVanishesWhileCopying(t *testing.T) {
	dir := writeStoreFiles(t)
	vanish(t, "000001.sst", 1)
	image, err := Take(dir)
	if err != nil {
		t.Fatalf("Take of %s returned %v, want an image holding the table that vanished once", dir, err)
	}
	if _, held := image["000001.sst"]; !held {
		t.Fatalf("Take returned an image without 000001.sst: the MANIFEST it copied names a table the image does not hold, and the store refuses that image")
	}
}

// TestTakeFailsWhenATableVanishesWhileCopying is BUG-0880: a store whose tables keep vanishing
// cannot be imaged consistently, and Take says so at the copy, naming the file, instead of handing
// back a torn image the store refuses later at the reopen.
func TestTakeFailsWhenATableVanishesWhileCopying(t *testing.T) {
	dir := writeStoreFiles(t)
	vanish(t, "000001.sst", -1)
	image, err := Take(dir)
	if err == nil {
		t.Fatalf("Take of %s returned an image of %d files and no error, want an error: the copy never settled into a consistent image", dir, len(image))
	}
	for _, want := range []string{"000001.sst", "between the listing and its read", "consistent"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Take's error %q does not name %q", err, want)
		}
	}
	if image != nil {
		t.Errorf("Take returned the image %v beside its error, want none: part of every file of a copy that never settled", len(image))
	}
}

// TestTakeRetriesWhenAVanishedMemtableLogMasksAVanishedTable is BUG-0880: a pass that reads a
// memtable log vanish and then a table vanish has two vanished files, and the log alone must not
// settle the copy. The table's removal tears the image the copied MANIFEST describes, so Take
// repeats and the next, clean pass yields an image that holds the table.
func TestTakeRetriesWhenAVanishedMemtableLogMasksAVanishedTable(t *testing.T) {
	dir := writeFiles(t, "000000.mem")
	vanishNames(t, map[string]int{"000000.mem": 1, "000001.sst": 1})
	image, err := Take(dir)
	if err != nil {
		t.Fatalf("Take of %s returned %v, want an image from the pass after the table came back", dir, err)
	}
	if _, held := image["000001.sst"]; !held {
		t.Fatalf("Take returned an image without 000001.sst: the vanished memtable log settled a copy in which a table had also vanished, so the MANIFEST the image holds names a table it does not")
	}
}

// TestTakeFailsWhenAVanishedMemtableLogMasksAVanishedTable is BUG-0880: when the log and the table
// vanish on every pass the copy never settles, and Take must name the table, whose removal is what
// tears the image, instead of the log it happened to read first.
func TestTakeFailsWhenAVanishedMemtableLogMasksAVanishedTable(t *testing.T) {
	dir := writeFiles(t, "000000.mem")
	vanishNames(t, map[string]int{"000000.mem": -1, "000001.sst": -1})
	image, err := Take(dir)
	if err == nil {
		t.Fatalf("Take of %s returned an image of %d files and no error, want an error: the copy never settled into a consistent image", dir, len(image))
	}
	for _, want := range []string{"000001.sst", "between the listing and its read", "consistent"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Take's error %q does not name %q", err, want)
		}
	}
	if image != nil {
		t.Errorf("Take returned the image %v beside its error, want none: part of every file of a copy that never settled", len(image))
	}
}

// TestTakeSkipsAMemtableLogThatVanishesWhileCopying keeps the rule the copy was written for: the
// flush that finished wrote its table before it removed its log, so an image without that log is
// still a state a power cut leaves, and the copy must not repeat for it.
func TestTakeSkipsAMemtableLogThatVanishesWhileCopying(t *testing.T) {
	dir := writeStoreFiles(t)
	vanish(t, "000002.mem", -1)
	image, err := Take(dir)
	if err != nil {
		t.Fatalf("Take of %s returned %v, want an image without the memtable log a flush removed", dir, err)
	}
	if _, held := image["000002.mem"]; held {
		t.Errorf("Take's image holds 000002.mem, which the store no longer has")
	}
	if _, held := image["000001.sst"]; !held {
		t.Errorf("Take's image is missing 000001.sst, which the store still has")
	}
}

// TestWriteKeepsTheHolesOfASparseFile: a store's value log is a file of twice its size limit that
// holds almost nothing, and an image that writes its zeros out takes that much disk for each
// image. A test that takes dozens of images at once then fills the temp filesystem. The image
// must read back byte for byte and take about the space of what the file really holds.
func TestWriteKeepsTheHolesOfASparseFile(t *testing.T) {
	const size = 64 << 20
	content := make([]byte, size)
	copy(content, "a value log's header")
	copy(content[size/2:], "an entry in the middle")
	copy(content[size-9:], "its tail.")
	dst := filepath.Join(t.TempDir(), "image")

	// The filesystem must keep holes at all, or the measure below says nothing about Write.
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.WriteFile(probe, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(probe, size); err != nil {
		t.Fatal(err)
	}
	if onDisk(t, probe) > size/8 {
		t.Skipf("the temp filesystem keeps no holes (an empty %d-byte file takes %d bytes), so the image's size on disk cannot be told from its content", size, onDisk(t, probe))
	}

	if err := Write(dst, Capture{"000001.vlog": content, "MANIFEST": []byte("the MANIFEST")}); err != nil {
		t.Fatalf("writing the image: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "000001.vlog"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("the image's value log does not read back as the bytes captured (%d bytes read, %d captured)", len(got), len(content))
	}
	if manifest, err := os.ReadFile(filepath.Join(dst, "MANIFEST")); err != nil || string(manifest) != "the MANIFEST" {
		t.Fatalf("the image's MANIFEST reads %q, %v", manifest, err)
	}
	if used := onDisk(t, filepath.Join(dst, "000001.vlog")); used > size/8 {
		t.Fatalf("a %d-byte value log holding under 100 bytes takes %d bytes of disk in the image: its zeros were written out, so every image of a store costs the full size of its value log", size, used)
	}
}

// onDisk is the space path takes on its filesystem, which is below its length when it has holes.
func onDisk(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Skipf("no block count for %s on this platform", path)
	}
	return stat.Blocks * 512
}
