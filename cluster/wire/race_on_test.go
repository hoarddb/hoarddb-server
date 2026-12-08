//go:build race

package wire

// raceEnabled lets a heap measurement that the collector's own noise can swing sit out the race
// detector, whose instrumentation on a loaded VM swings it past the limit it is judged by
// (BUG-0843). The detector finds nothing in a single-goroutine test.
const raceEnabled = true
