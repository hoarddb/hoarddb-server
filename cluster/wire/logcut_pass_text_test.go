package wire

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestTheBootLineNamesTheLogPolicy: the line after the boot replay says what the node removes by itself, with
// the window and the cap, "keeps every record" when the policy cannot bound the log, and nothing for a node
// with no policy. [BREAK: the old sentence]
func TestTheBootLineNamesTheLogPolicy(t *testing.T) {
	report := LogRetentionReport{Retained: storage.WALRetention{Segments: 3, Bytes: 192 << 20}}
	name := func(uint64) string { return "app" }
	tests := []struct {
		name   string
		policy *LogPolicy
		want   string
	}{
		{"window and cap", &LogPolicy{Window: 30 * time.Minute, MaxBytes: 4 << 30}, "removes by itself what is older than 30m0s or over 4.0 GiB once nothing needs it"},
		{"no age window", &LogPolicy{Window: 0, MaxBytes: 4 << 30}, "removes by itself everything nothing needs"},
		{"cannot bound", &LogPolicy{Window: 1000000 * time.Hour, MaxBytes: math.MaxInt64}, "keeps every record"},
		{"nil policy", nil, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			report.Policy = tc.policy
			text := formatLogRetention(report, name)
			if tc.want == "" {
				if strings.Contains(text, "by itself") || strings.Contains(text, "keeps every record") {
					t.Errorf("a node with no policy says %q", text)
				}
				return
			}
			if !strings.Contains(text, tc.want) {
				t.Errorf("the boot line %q does not say %q", text, tc.want)
			}
		})
	}
}

// TestThePassDoneLineIsItsOwn: the pass's line opens "log retention:" and never tells the operator to create the
// sentinel to run it again.
func TestThePassDoneLineIsItsOwn(t *testing.T) {
	outcome := LogCutOutcome{Removed: 3, Bytes: 192 << 20, CutAt: 900, Policy: 800}
	text := formatLogPassDone(outcome, storage.WALRetention{Segments: 2, Bytes: 128 << 20}, &LogPolicy{Window: 30 * time.Minute, MaxBytes: 4 << 30})
	for _, want := range []string{"log retention: removed 3 segments (192.0 MiB) older than 30m0s or over 4.0 GiB, below log sequence 800;", "the log now holds 128.0 MiB in 2 segments"} {
		if !strings.Contains(text, want) {
			t.Errorf("the done line %q does not say %q", text, want)
		}
	}
	if strings.Contains(text, "CUT_LOG_ONCE") {
		t.Errorf("the done line %q mentions the sentinel", text)
	}
}
