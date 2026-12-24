package server

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

type fakeRestarts []wire.MemoryRestart

func (f fakeRestarts) MemoryRestarts(context.Context) []wire.MemoryRestart { return f }

// TestRingNodeLogsOneRestartLinePerMemoryDatabase pins the start-up notice a memory database
// owes its operator: one line each, saying it came back empty.
func TestRingNodeLogsOneRestartLinePerMemoryDatabase(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&out, nil))
	logMemoryRestarts(context.Background(), logger, fakeRestarts{
		{Database: "sessions", Buckets: 2},
		{Database: "scratch", Buckets: 0},
	})
	text := out.String()
	if got := strings.Count(text, "restarted empty"); got != 2 {
		t.Fatalf("want 2 restart lines, got %d:\n%s", got, text)
	}
	for _, name := range []string{"sessions", "scratch"} {
		if !strings.Contains(text, "database "+name+" (storage: memory)") {
			t.Fatalf("no line for %s:\n%s", name, text)
		}
	}
}
