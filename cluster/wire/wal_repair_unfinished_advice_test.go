package wire

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestRingRefusalUnfinishedRepairNamesTheCommand pins the ring node's advice
// for an interrupted repair: the refusal names the segment, offset, aside
// directory and the repair command, and the advice adds the safety fact.
func TestRingRefusalUnfinishedRepairNamesTheCommand(t *testing.T) {
	ringDir := t.TempDir()
	asideDir := filepath.Join(ringDir, "wal-repair-20261219T101500Z")
	markerPath := filepath.Join(ringDir, "wal", "repair-in-progress")
	cases := []struct {
		name       string
		unfinished *storage.WALRepairUnfinishedError
		want       []string
		notWant    []string
		advice     string
	}{
		{
			name: "parseable marker",
			unfinished: &storage.WALRepairUnfinishedError{
				Segment:    "wal_00014.log",
				Offset:     66925270,
				AsideDir:   asideDir,
				MarkerPath: markerPath,
			},
			want:   []string{"wal_00014.log:66925270", asideDir, "hoarddb-server -repair-log wal_00014.log:66925270"},
			advice: "safe to run again",
		},
		{
			name: "unparsable marker",
			unfinished: &storage.WALRepairUnfinishedError{
				MarkerPath: markerPath,
				Cause:      errors.New("repair-in-progress is not one line"),
			},
			want: []string{
				markerPath,
				"Restore the marker " + markerPath + " first as '<segment> <offset> <aside directory>'",
				"naming the earlier -repair-log run's aside directory beside " + ringDir + ", then run the repair again",
				"then run -repair-log again",
			},
			notWant: []string{
				"hoarddb-server -repair-log",
				"aside directory beside " + filepath.Dir(markerPath) + ",",
			},
			advice: "aside directory beside " + ringDir + ", then run the repair again",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ringRefusalWithAdvice(tc.unfinished, ringDir, false, false, 0)
			var refusal *RingStoreRefusal
			if !errors.As(err, &refusal) {
				t.Fatalf("ringRefusalWithAdvice = %v (%T), want *RingStoreRefusal", err, err)
			}
			var kept *storage.WALRepairUnfinishedError
			if !errors.As(err, &kept) {
				t.Fatalf("the advice hides WALRepairUnfinishedError: %v", err)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal = %v, want it to name %q", err, want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(err.Error(), notWant) {
					t.Errorf("refusal = %v, want it not to name %q", err, notWant)
				}
			}
			if !strings.Contains(refusal.Advice, tc.advice) {
				t.Errorf("advice = %q, want it to say %q", refusal.Advice, tc.advice)
			}
		})
	}
}
