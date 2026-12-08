package server

// A heap pop on a cluster of mixed memtable sizes (pop-n D3's blocker). The
// pop is one logged write whose batch is its deletes, so the owner at 64 MiB
// can commit a pop that the 32 MiB replica cannot. That replica must stall on
// it, as it does on a batch put, and never acknowledge it as applied while it
// keeps the entries its owner removed.

const (
	// longIDHeapEntries is a whole pop({limit: 100}).
	longIDHeapEntries = 100
	// longIDBytes is each entry's id. The id is part of a heap key, so a pop
	// of every entry deletes about 6.4 MB of keys: over a 32 MiB member's
	// 5 MB atomic batch, under a 64 MiB member's.
	longIDBytes = 64_000
)
