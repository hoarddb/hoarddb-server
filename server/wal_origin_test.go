package server

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestNoProductionCallerAppendsWithoutAnOrigin: an entry appended with
// WAL.Append carries no origin, so a replay cannot tell whether this node wrote
// it or applied it for another. Every production append goes through
// Cluster.appendWAL, which requires one.
func TestNoProductionCallerAppendsWithoutAnOrigin(t *testing.T) {
	bareAppend := regexp.MustCompile(`\bwal\.Append\(`)
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing the server package: %v", err)
	}
	checked := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		checked++
		if location := bareAppend.FindIndex(source); location != nil {
			line := strings.Count(string(source[:location[0]]), "\n") + 1
			t.Errorf("%s:%d appends to the write-ahead log with no origin; use AppendFrom through Cluster.appendWAL", file, line)
		}
	}
	if checked < 10 {
		t.Fatalf("looked at %d production files; the glob found the wrong directory", checked)
	}
}
