package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// fillProbePayload fills dst with pseudorandom bytes. halfZero zeroes every
// even byte, so length words read as plausible lengths far more often than in
// random data; the last byte is kept non-zero so the segment's non-zero extent
// reaches the end of the file.
func fillProbePayload(dst []byte, halfZero bool, seed uint64) {
	x := seed
	if x == 0 {
		x = 0x9e3779b97f4a7c15
	}
	next := func() uint64 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return x
	}
	whole := len(dst) / 8
	for i := 0; i < whole; i++ {
		var word [8]byte
		binary.BigEndian.PutUint64(word[:], next())
		if halfZero {
			word[0], word[2], word[4], word[6] = 0, 0, 0, 0
		}
		copy(dst[i*8:i*8+8], word[:])
	}
	for i := whole * 8; i < len(dst); i++ {
		dst[i] = byte(next())
		if halfZero && i%2 == 0 {
			dst[i] = 0
		}
	}
	if len(dst) > 0 {
		dst[len(dst)-1] |= 1
	}
}

// probeEntrySize is the on-disk framed size of one entry with the given
// bucket, key and payload lengths, in the terminal's v2 format.
func probeEntrySize(sealed bool, bucket, key string, payloadLen int) int64 {
	bodyLen := walSeqFieldLen + 1 + 4 + len(bucket) + 4 + len(key) + payloadLen
	if sealed {
		return int64(bodyLen + 8 + walNonceLen + walTagLen)
	}
	return int64(8 + bodyLen)
}

// walProbeCounts is the work one probe reported through the test seam.
type walProbeCounts struct {
	checksumBytes  int64
	successorReads int64
	windowRefills  int64
}

// captureProbeWork installs the test seam and returns the last work counts
// reported for segment.
func captureProbeWork(t *testing.T, segment string) *walProbeCounts {
	t.Helper()
	previous := walProbeWorkObserver
	t.Cleanup(func() { walProbeWorkObserver = previous })
	counted := &walProbeCounts{checksumBytes: -1, successorReads: -1, windowRefills: -1}
	walProbeWorkObserver = func(name string, checksumBytes, successorReads, windowRefills int64) {
		if name == segment {
			counted.checksumBytes = checksumBytes
			counted.successorReads = successorReads
			counted.windowRefills = windowRefills
		}
	}
	return counted
}

// writeDamagedSecondEntry64MiB writes a 64 MiB plain segment of five entries
// whose second entry is damaged, leaving three whole frames after it. The big
// payloads are random or half-zero.
func writeDamagedSecondEntry64MiB(t *testing.T, dir string, halfZero bool) (image []byte, offsets []int) {
	t.Helper()
	const (
		limit  = int64(64 << 20)
		small1 = 16
		small2 = 64
		small5 = 32
	)
	bucket := "bucket"
	over := probeEntrySize(false, bucket, "key3", 0)
	fixed := int64(WALSegmentHeaderLen) + 3*over + int64(small1+small2+small5)
	remaining := limit - fixed - 2*over
	p3 := remaining / 2
	p4 := remaining - p3
	if p3 <= 0 || p4 <= 0 {
		t.Fatalf("64 MiB segment leaves no room for the two big entries: %d and %d", p3, p4)
	}
	w, err := OpenWALWithOptions(dir, nil, WALOptions{SegmentBytes: limit})
	if err != nil {
		t.Fatalf("opening a 64 MiB-segment log: %v", err)
	}
	buf1 := make([]byte, small1)
	buf2 := make([]byte, small2)
	buf5 := make([]byte, small5)
	fillProbePayload(buf1, halfZero, 1)
	fillProbePayload(buf2, halfZero, 2)
	fillProbePayload(buf5, halfZero, 5)
	big3 := make([]byte, p3)
	big4 := make([]byte, p4)
	fillProbePayload(big3, halfZero, 3)
	fillProbePayload(big4, halfZero, 4)
	for _, entry := range []struct {
		key     string
		payload []byte
	}{
		{"key1", buf1},
		{"key2", buf2},
		{"key3", big3},
		{"key4", big4},
		{"key5", buf5},
	} {
		if _, err := w.Append(bucket, OpInsert, []byte(entry.key), entry.payload); err != nil {
			t.Fatalf("appending %s to the 64 MiB segment: %v", entry.key, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing the 64 MiB log: %v", err)
	}
	path := segmentFilePath(dir, 1)
	image, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the 64 MiB segment: %v", err)
	}
	if len(image) != int(limit) {
		t.Fatalf("segment size = %d bytes, want %d", len(image), limit)
	}
	offsets, _ = entryOffsetsOf(t, image)
	if len(offsets) != 5 {
		t.Fatalf("entryOffsetsOf found %d entries, want 5", len(offsets))
	}
	image[offsets[1]+20] ^= 0xff // inside entry 2, so its checksum fails
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatalf("writing the damaged 64 MiB segment: %v", err)
	}
	return image, offsets
}

// writeTornLargeBlob64MiB writes a valid segment with a 65 MiB blob entry and
// truncates it to 64 MiB inside that blob, so the scan stops at the blob's
// header and leaves almost 64 MiB of torn payload to probe.
func writeTornLargeBlob64MiB(t *testing.T, dir string, halfZero bool) (path string, limit, blobStart int64, prefix []byte) {
	t.Helper()
	limit = 64 << 20
	const bucket = "bucket"
	entry1 := probeEntrySize(false, bucket, "key1", 16)
	blobStart = int64(WALSegmentHeaderLen) + entry1
	w, err := OpenWALWithOptions(dir, nil, WALOptions{SegmentBytes: 128 << 20})
	if err != nil {
		t.Fatalf("opening the large-blob log: %v", err)
	}
	first := make([]byte, 16)
	fillProbePayload(first, halfZero, 11)
	blob := make([]byte, 65<<20)
	fillProbePayload(blob, halfZero, 12)
	if _, err := w.Append(bucket, OpInsert, []byte("key1"), first); err != nil {
		t.Fatalf("appending the entry before the blob: %v", err)
	}
	if _, err := w.Append(bucket, OpInsert, []byte("key2"), blob); err != nil {
		t.Fatalf("appending the 65 MiB blob: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing the large-blob log: %v", err)
	}
	path = segmentFilePath(dir, 1)
	if err := os.Truncate(path, limit); err != nil {
		t.Fatalf("truncating the segment inside the blob: %v", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("opening the truncated segment: %v", err)
	}
	if _, err := f.WriteAt([]byte{0xff}, limit-1); err != nil {
		_ = f.Close()
		t.Fatalf("making the segment's last byte non-zero: %v", err)
	}
	prefix = make([]byte, blobStart)
	if _, err := f.ReadAt(prefix, 0); err != nil {
		_ = f.Close()
		t.Fatalf("reading the intact prefix: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("closing the truncated segment: %v", err)
	}
	return path, limit, blobStart, prefix
}

// requireProbeWorkWithinCaps checks the three work counters against the caps
// and window-refill bound for a probe whose scan stopped at stop with size
// bytes in the segment.
func requireProbeWorkWithinCaps(t *testing.T, counted *walProbeCounts, remaining, minFrame int64, whole int) {
	t.Helper()
	if counted.checksumBytes < 0 {
		t.Fatal("the work counter seam was not called")
	}
	if counted.checksumBytes > 2*remaining {
		t.Errorf("probe checksummed %d bytes, above the cap 2*%d = %d", counted.checksumBytes, remaining, 2*remaining)
	}
	successorCap := 2 * ((remaining + minFrame - 1) / minFrame)
	if counted.successorReads > successorCap {
		t.Errorf("probe made %d successor reads, above the cap %d", counted.successorReads, successorCap)
	}
	refillCap := (remaining+(1<<20)-1)/(1<<20) + int64(whole) + 1
	if counted.windowRefills > refillCap {
		t.Errorf("probe refilled the window %d times, above the bound %d", counted.windowRefills, refillCap)
	}
}

// fillSmallBigEndianIntegers fills dst with ascending big-endian uint64 values
// whose top four bytes are zero, so four zero bytes appear in a row.
func fillSmallBigEndianIntegers(dst []byte, first uint64) {
	for i := 0; i+8 <= len(dst); i += 8 {
		binary.BigEndian.PutUint64(dst[i:i+8], first+uint64(i/8))
	}
	if tail := len(dst) % 8; tail > 0 {
		for i := len(dst) - tail; i < len(dst); i++ {
			dst[i] = byte(first + uint64(i))
		}
	}
	if len(dst) > 0 {
		dst[len(dst)-1] |= 1
	}
}

// writeDamagedFirstEntrySmallIntsAfterSkip64MiB writes a 64 MiB segment 2
// right after a skip to 5+2^32. Segment 2's first entry fills almost the whole
// segment with small big-endian integers and is damaged, with four whole small
// entries after it. The nearest lower segment ends at sequence 5, so the
// probe's floor is the skip and its last good sequence is low.
func writeDamagedFirstEntrySmallIntsAfterSkip64MiB(t *testing.T, dir string) (stop, size int64, image []byte) {
	t.Helper()
	writeLog(t, dir, nil, 5)
	const limit = int64(64 << 20)
	w, err := OpenWALWithOptions(dir, nil, WALOptions{SegmentBytes: limit})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	moved, err := w.FastForward(5 + (1 << 32))
	if err != nil || !moved {
		closeWAL(t, w)
		t.Fatalf("FastForward moved=%v err=%v", moved, err)
	}
	const bucket = "bucket"
	keys := []string{"key1", "key2", "key3", "key4", "key5"}
	over := probeEntrySize(false, bucket, keys[0], 0)
	smallLens := []int{16, 32, 48, 16}
	fixed := int64(WALSegmentHeaderLen) + 5*over + int64(16+32+48+16)
	bigLen := limit - fixed
	if bigLen <= 0 {
		closeWAL(t, w)
		t.Fatalf("no room for the large first entry: %d bytes", bigLen)
	}
	payloads := make([][]byte, 5)
	big := make([]byte, bigLen)
	fillSmallBigEndianIntegers(big, 1)
	payloads[0] = big
	for i, n := range smallLens {
		payload := make([]byte, n)
		fillSmallBigEndianIntegers(payload, 1000+uint64(i))
		payloads[i+1] = payload
	}
	for i := range keys {
		if _, err := w.Append(bucket, OpInsert, []byte(keys[i]), payloads[i]); err != nil {
			closeWAL(t, w)
			t.Fatalf("appending entry %d: %v", i+1, err)
		}
	}
	closeWAL(t, w)
	path := segmentFilePath(dir, 2)
	image, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading segment 2: %v", err)
	}
	if int64(len(image)) != limit {
		t.Fatalf("segment 2 is %d bytes, want %d", len(image), limit)
	}
	offsets, _ := entryOffsetsOf(t, image)
	if len(offsets) != 5 {
		t.Fatalf("segment 2 holds %d entries, want 5", len(offsets))
	}
	image[offsets[0]+20] ^= 0xff
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatalf("writing damaged segment 2: %v", err)
	}
	return int64(offsets[0]), int64(len(image)), image
}

// craftCappedSegment writes a segment whose scan stops at a zero word followed
// by crafted frames that pass the length, sequence and successor checks but
// fail their checksums, so the probe keeps checksumming until it hits the cap.
func craftCappedSegment(t *testing.T, dir string, keys WALKeySource) (stop int64, image []byte) {
	t.Helper()
	raw := writeLog(t, dir, keys, 1)
	format, err := parseWALv3Header(raw[:WALSegmentHeaderLen])
	if err != nil {
		t.Fatalf("parsing the segment header: %v", err)
	}
	// The slot and successor are chosen so the cap is within 8 bytes of a
	// whole multiple of one candidate's checksum bytes: a count that leaves
	// out the 8-byte generation lets one more candidate cross the cap.
	slots := 100
	slot, successor, framing := 17, 3, 8
	if format.sealed {
		slots, successor = 101, 7
		slot, framing = 17, 16
	}
	length := successor*slot - framing
	image = append([]byte(nil), raw...)
	stop = int64(len(image))
	image = append(image, make([]byte, 8)...) // zero word: the scan stops here
	for i := 0; i < slots; i++ {
		slotBytes := make([]byte, slot)
		word := uint64(uint32(length)) | uint64(0xdeadbeef)<<32
		binary.BigEndian.PutUint64(slotBytes[0:8], word)
		binary.BigEndian.PutUint64(slotBytes[8:16], uint64(2+i))
		for j := 16; j < slot; j++ {
			slotBytes[j] = 0xaa
		}
		image = append(image, slotBytes...)
	}
	base := int(stop) + 8
	for i := slots - 1; i >= 0; i-- {
		y := base + i*slot
		var crc uint32
		if format.sealed {
			crc = format.checksum(image[y+8:y+16], image[y+16:y+16+length])
		} else {
			crc = format.checksum(nil, image[y+8:y+8+length])
		}
		bad := crc ^ 0xffffffff
		if bad == 0 {
			bad = 1
		}
		word := uint64(uint32(length)) | uint64(bad)<<32
		binary.BigEndian.PutUint64(image[y:y+8], word)
	}
	if err := os.WriteFile(segmentFilePath(dir, 1), image, 0o600); err != nil {
		t.Fatalf("writing the capped segment: %v", err)
	}
	return stop, image
}

// TestWALProbeStaysWithinItsBudget: the 64 MiB middle-damage and torn-blob
// probes stay within the checksum cap and the wall-clock budget, and a probe
// that hits the cap refuses with Undecided and changes nothing. Break the
// damaged-second-entry guard by making the probe report no whole frame; break
// the cap guard by reporting more checksum bytes than the cap allows or by
// removing the cap check; break the torn-blob guard by refusing any non-zero
// extent after the scan stops.
func TestWALProbeStaysWithinItsBudget(t *testing.T) {
	for _, halfZero := range []bool{false, true} {
		shape := "random"
		if halfZero {
			shape = "half-zero"
		}
		// The 64 MiB cost cases use plain segments: the probe reads the
		// segment's on-disk bytes before any decryption, so plain is where the
		// half-zero payload shape reaches it.
		t.Run("damaged-second-entry/"+shape, func(t *testing.T) {
			dir := t.TempDir()
			image, offsets := writeDamagedSecondEntry64MiB(t, dir, halfZero)
			path := segmentFilePath(dir, 1)
			counted := captureProbeWork(t, segmentFileName(1))
			start := time.Now()
			w, err := OpenWAL(dir, nil)
			elapsed := time.Since(start)
			if err == nil {
				_ = w.Close()
				t.Fatal("OpenWAL accepted a damaged second entry with whole frames after it")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Offset != int64(offsets[1]) || damaged.LastGoodSeq != 1 || damaged.LastGoodOffset != int64(offsets[0]) {
				t.Errorf("damage at offset %d (last good sequence %d at offset %d), want offset %d (sequence 1 at offset %d)",
					damaged.Offset, damaged.LastGoodSeq, damaged.LastGoodOffset, offsets[1], offsets[0])
			}
			if damaged.Whole != 3 || damaged.FirstWholeSeq != 3 || damaged.LastWholeSeq != 5 || damaged.Undecided {
				t.Errorf("whole frames = %d (sequences %d to %d), undecided %v; want 3 (3 to 5), decided",
					damaged.Whole, damaged.FirstWholeSeq, damaged.LastWholeSeq, damaged.Undecided)
			}
			remaining := int64(len(image) - offsets[1])
			requireProbeWorkWithinCaps(t, counted, remaining, walSegmentFormat{}.probeMinFrame(), damaged.Whole)
			checkProbeWallClock(t, "damaged-second-entry/"+shape, elapsed)
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the segment after the refusal: %v", err)
			}
			if !bytes.Equal(after, image) {
				t.Fatal("the refused open changed the damaged segment")
			}
		})

		t.Run("torn-large-blob/"+shape, func(t *testing.T) {
			dir := t.TempDir()
			path, limit, blobStart, prefix := writeTornLargeBlob64MiB(t, dir, halfZero)
			counted := captureProbeWork(t, segmentFileName(1))
			start := time.Now()
			w, err := OpenWAL(dir, nil)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("OpenWAL on a torn blob = %v, want the torn tail cut", err)
			}
			defer closeWAL(t, w)
			if got := w.LastSequence(); got != 1 {
				t.Errorf("LastSequence() = %d, want 1", got)
			}
			recovery := w.Recovery()
			if recovery == nil || recovery.Segment != 1 || recovery.RecoveredTo != blobStart {
				t.Fatalf("Recovery() = %+v, want segment 1 cut at the blob start %d", recovery, blobStart)
			}
			if want := limit - blobStart; recovery.DroppedBytes != want {
				t.Errorf("Recovery.DroppedBytes = %d, want %d", recovery.DroppedBytes, want)
			}
			remaining := limit - blobStart
			requireProbeWorkWithinCaps(t, counted, remaining, walSegmentFormat{}.probeMinFrame(), 0)
			checkProbeWallClock(t, "torn-large-blob/"+shape, elapsed)
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the cut segment: %v", err)
			}
			if int64(len(after)) != blobStart || !bytes.Equal(after, prefix) {
				t.Fatalf("segment after the cut is %d bytes, want the %d-byte prefix unchanged", len(after), blobStart)
			}
		})
	}

	for _, mode := range walKeyModes {
		t.Run("capped/"+mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			stop, image := craftCappedSegment(t, dir, keys)
			path := segmentFilePath(dir, 1)
			counted := captureProbeWork(t, segmentFileName(1))
			w, err := OpenWAL(dir, keys)
			if err == nil {
				_ = w.Close()
				t.Fatal("OpenWAL cut a segment whose probe hit its checksum cap")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError with Undecided", err, err)
			}
			if !damaged.Undecided {
				t.Errorf("Undecided = false on a probe that hit its cap: %+v", *damaged)
			}
			if damaged.Offset != stop || damaged.LastGoodSeq != 1 || damaged.LastGoodOffset != int64(WALSegmentHeaderLen) {
				t.Errorf("damage at offset %d (last good sequence %d at offset %d), want offset %d (sequence 1 at offset %d)",
					damaged.Offset, damaged.LastGoodSeq, damaged.LastGoodOffset, stop, WALSegmentHeaderLen)
			}
			if !strings.Contains(damaged.Error(), "could not tell within its time budget whether whole entries follow it") {
				t.Errorf("undecided error lacks the budget text: %s", damaged.Error())
			}
			remaining := int64(len(image)) - stop
			if counted.checksumBytes <= 0 {
				t.Errorf("probe counted %d checksum bytes before hitting its cap, want more than 0", counted.checksumBytes)
			}
			requireProbeWorkWithinCaps(t, counted, remaining, walSegmentFormat{sealed: mode.name == "sealed"}.probeMinFrame(), damaged.Whole)
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the segment after the undecided refusal: %v", err)
			}
			if !bytes.Equal(after, image) {
				t.Fatal("the undecided refusal changed the segment")
			}
			if segments := (&WAL{dir: dir}).listSegments(); len(segments) != 1 {
				t.Errorf("the undecided refusal left %d segments, want only %s", len(segments), segmentFileName(1))
			}
		})
	}

	t.Run("after-skip-small-ints", func(t *testing.T) {
		dir := t.TempDir()
		stop, size, image := writeDamagedFirstEntrySmallIntsAfterSkip64MiB(t, dir)
		counted := captureProbeWork(t, segmentFileName(2))
		before := u2SnapshotAll(t, dir)
		start := time.Now()
		w, err := OpenWAL(dir, nil)
		elapsed := time.Since(start)
		if err == nil {
			closeWAL(t, w)
			t.Fatal("OpenWAL cut the first frame after a 2^32 skip, want a refusal")
		}
		var damaged *WALDamagedError
		if !errors.As(err, &damaged) {
			t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
		}
		remaining := size - stop
		requireProbeWorkWithinCaps(t, counted, remaining, walSegmentFormat{}.probeMinFrame(), damaged.Whole)
		checkProbeWallClock(t, "after-skip-small-ints", elapsed)
		u2RequireSnapshotUnchanged(t, dir, before)
		if got, readErr := os.ReadFile(segmentFilePath(dir, 2)); readErr != nil || !bytes.Equal(got, image) {
			t.Fatalf("the refused open changed segment 2 (read err %v)", readErr)
		}
	})
}
