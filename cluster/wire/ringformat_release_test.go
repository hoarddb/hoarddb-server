package wire

import "testing"

// The release a behind directory is sent to is the one that can apply the finalize to the refusing
// node's Min: ReleaseOf(Min), whatever the format found says. A rule that picked the highest level
// whose format is at most the found one named a build that cannot connect to the cluster.
func TestTheBehindFormatNamesTheReleaseOfTheRefusingNodesMin(t *testing.T) {
	rows := map[uint8]int{1: 14, 7: 15, 8: 16, 9: 17}
	if got := (ringFormatRule{rows: rows, min: 9}).releaseBehind(); got != "the release that wrote it" {
		t.Errorf("min 9 names %q, want the fallback: no release carries level 9", got)
	}
	if got := (ringFormatRule{rows: rows, min: 8}).releaseBehind(); got != "release 1.4" {
		t.Errorf("min 8 names %q, want release 1.4", got)
	}
	if got := (ringFormatRule{rows: rows, min: 7}).releaseBehind(); got != "release 1.3" {
		t.Errorf("min 7 names %q, want release 1.3", got)
	}
	if got := (ringFormatRule{rows: rows, min: 1}).releaseBehind(); got != "release 1.1" {
		t.Errorf("min 1 names %q, want release 1.1", got)
	}
}
