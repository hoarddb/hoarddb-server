//go:build race

package harness_test

// raceEnabled lets a timing test shrink and stop timing under the race detector, whose
// instrumentation slows a restart hold of tens of thousands of pairs past any bound worth
// asserting (BUG-0973: 25 databases took over 100 s under -race on a pool VM).
const raceEnabled = true
