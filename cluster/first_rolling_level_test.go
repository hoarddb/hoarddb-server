package cluster

import "testing"

// TestFirstRollingLevelIsSeven: there is no v1.2 to v1.3 path (owner, 2026-12-03), so the build
// declares the range 7 to 7 and reads the format of level 7 only. At 6 the build would declare 6
// to 7, read format 14 and open a v1.2 directory, then refuse its level-6 snapshot late, with
// replace-node advice that cannot work while every member refuses.
func TestFirstRollingLevelIsSeven(t *testing.T) {
	if got := FirstRollingLevel(); got != 7 {
		t.Fatalf("FirstRollingLevel = %d, want 7 (the first level v1.3 reads)", got)
	}
	if r := BuildStateRange(); r.Min != 7 || r.Max != StateLevel || r.Writes != StateLevel {
		t.Fatalf("BuildStateRange = %+v, want {7, %d, %d}", r, StateLevel, StateLevel)
	}
}
