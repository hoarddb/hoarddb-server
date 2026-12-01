package server

import (
	"testing"
)

// TestReplBatchEnd pins the cut itself: 64 entries or 8 MiB, whichever comes
// first, and an entry that is alone over the bound is a batch of one.
func TestReplBatchEnd(t *testing.T) {
	entryOf := func(size int) ReplEntry { return ReplEntry{Payload: make([]byte, size)} }
	repeat := func(size, count int) []ReplEntry {
		entries := make([]ReplEntry, count)
		for i := range entries {
			entries[i] = entryOf(size)
		}
		return entries
	}
	cases := []struct {
		name    string
		entries []ReplEntry
		start   int
		want    int
	}{
		{"small entries are cut by count", repeat(100, 200), 0, maxReplBatch},
		{"600 KiB entries are cut by bytes", repeat(600<<10, 70), 0, 13},
		{"a cut that starts mid-slice", repeat(600<<10, 70), 13, 26},
		{"one entry over the bound ships alone", append([]ReplEntry{entryOf(20 << 20)}, repeat(1000, 5)...), 0, 1},
		{"an entry that would cross the bound starts the next batch", append(repeat(5<<20, 1), entryOf(4<<20)), 0, 1},
		{"the tail is one short batch", repeat(1000, 3), 0, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := replBatchEnd(tc.entries, tc.start); got != tc.want {
				t.Errorf("replBatchEnd(start %d) = %d, want %d", tc.start, got, tc.want)
			}
		})
	}
}
