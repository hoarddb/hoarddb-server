package cli

import (
	"errors"
	"testing"
)

// requireRefused fails unless err is a *RefusedError with exactly message.
func requireRefused(t *testing.T, err error, message string) {
	t.Helper()
	var refused *RefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("returned %v (%T), want a *RefusedError %q", err, err, message)
	}
	if refused.Message != message {
		t.Errorf("RefusedError.Message = %q, want %q", refused.Message, message)
	}
	if info := classify(err); info.Code != "REFUSED" || info.Exit != ExitRefused {
		t.Errorf("classify = %s exit %d, want REFUSED exit %d", info.Code, info.Exit, ExitRefused)
	}
}

// TestFoundFalseAllowList pins the classifier's table itself, including the
// shapes that must NOT be taken for an absence.
func TestFoundFalseAllowList(t *testing.T) {
	tests := []struct {
		message string
		want    foundKind
	}{
		{"document not found", foundAbsent},
		{"queue is empty", foundAbsent},
		{"heap is empty", foundAbsent},
		{`blob "k" not found in app.Files — keys are exact; db.Files.count() shows how many the bucket holds`, foundAbsent},
		{`blob "k" not found in app.Files`, foundAbsent},
		{"", foundEmpty},
		{"hash get failed: disk I/O error", foundRefused},
		{"queue pop failed: disk I/O error", foundRefused},
		{"find not supported for bucket type fifo", foundRefused},
		{"key required", foundRefused},
		{"document not found in the catalog", foundRefused},
		{"blob read failed: not found in cache", foundRefused},
	}
	for _, tc := range tests {
		if got := foundFalse(tc.message); got != tc.want {
			t.Errorf("foundFalse(%q) = %v, want %v", tc.message, got, tc.want)
		}
	}
}
