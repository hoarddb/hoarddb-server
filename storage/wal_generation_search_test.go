package storage

import (
	"bytes"
	"testing"
)

// TestWALNearGenerationDeltaMatchesADirectChecksum: the one-entry header check
// finds a damaged generation from the checksum difference alone. For entries
// of several lengths, a large one among them so the zero-run map is built from
// many squarings, the change it returns is the change that was made, checked
// against the checksum computed directly under the damaged generation; and a
// changed entry byte with the generation untouched yields no change. Break by
// feeding the zero run in the wrong order or by an off-by-one in the covered
// length: the direct and derived checksums then disagree.
func TestWALNearGenerationDeltaMatchesADirectChecksum(t *testing.T) {
	const gen = uint64(0x5a17c0de12345678)
	format := walSegmentFormat{v2: true, gen: gen}
	for _, covered := range []int{13, 77, 4096, 1<<20 + 3} {
		payload := bytes.Repeat([]byte{0x6b, 0x01, 0xf3}, covered/3+1)[:covered]
		stored := format.checksum(nil, payload)
		for _, delta := range []uint64{1, 1 << 63, 1<<5 | 1<<40} {
			damaged := walSegmentFormat{v2: true, gen: gen ^ delta}
			diff := stored ^ damaged.checksum(nil, payload)
			got, found := nearGenerationDelta(diff, int64(covered))
			if !found || got != delta {
				t.Errorf("covered %d, delta %016x: nearGenerationDelta = %016x, %v; want %016x, true", covered, delta, got, found, delta)
			}
		}
		changed := append([]byte(nil), payload...)
		changed[covered/2] ^= 0x10
		if got, found := nearGenerationDelta(stored^format.checksum(nil, changed), int64(covered)); found {
			t.Errorf("covered %d: a changed entry byte read as generation change %016x", covered, got)
		}
	}
}
