package cli

import (
	"strings"
	"testing"
)

// TestTheGateNeedsATerminalAtBothEnds: stdout, stdin and a TERM that can take
// the display, all three.
func TestTheGateNeedsATerminalAtBothEnds(t *testing.T) {
	for _, row := range []struct {
		name                          string
		stdout, stdin, termCanDisplay bool
		want                          bool
	}{
		{"a terminal at both ends", true, true, true, true},
		{"stdout redirected", false, true, true, false},
		{"stdin piped", true, false, true, false},
		{"TERM dumb or unset", true, true, false, false},
		{"nothing is a terminal", false, false, false, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := documentDecorationAllowed(row.stdout, row.stdin, row.termCanDisplay); got != row.want {
				t.Fatalf("documentDecorationAllowed(%v, %v, %v) = %v, want %v", row.stdout, row.stdin, row.termCanDisplay, got, row.want)
			}
		})
	}
}

// TestEveryStatementKindIsSortedIntoKeepOrForget keeps the invalidation list
// honest: a statement that is not known to leave declarations alone forgets.
func TestEveryStatementKindIsSortedIntoKeepOrForget(t *testing.T) {
	for _, row := range []struct {
		cmd    Cmd
		forget bool
	}{
		{Cmd{Type: "bucket", Method: "find"}, false},
		{Cmd{Type: "bucket", Method: "insert"}, false},
		{Cmd{Type: "global", Method: "show"}, false},
		{Cmd{Type: "global", Method: "use"}, false},
		{Cmd{Type: "admin", Method: "create_bucket"}, true},
		{Cmd{Type: "admin", Method: "alter_bucket"}, true},
		{Cmd{Type: "admin", Method: "drop_bucket"}, true},
		{Cmd{Type: "admin", Method: "drop_database"}, true},
		{Cmd{Type: "restore"}, true},
		{Cmd{Type: "global", Method: "connect"}, true},
		{Cmd{Type: "global", Method: "migrate"}, true},
		{Cmd{Type: "bucket", Method: "a-verb-from-a-newer-cli"}, true},
	} {
		if got := forgetsDeclarations(&row.cmd); got != row.forget {
			t.Errorf("forgetsDeclarations(%s %s) = %v, want %v", row.cmd.Type, row.cmd.Method, got, row.forget)
		}
	}
}

// TestTheEngineWordGainsTheStoreSuffixFromTheTable: the wire carries hash,
// btree, fifo, lifo, heap, blob; the display spells them as a declaration does.
func TestTheEngineWordGainsTheStoreSuffixFromTheTable(t *testing.T) {
	for _, row := range []struct{ wire, shown string }{
		{"hash", "hashStore"}, {"btree", "btreeStore"}, {"fifo", "fifoStore"},
		{"lifo", "lifoStore"}, {"heap", "heapStore"}, {"blob", "blobStore"}, {"quasar", "quasar"},
	} {
		if got := engineDisplayWord(row.wire); got != row.shown {
			t.Errorf("engineDisplayWord(%q) = %q, want %q", row.wire, got, row.shown)
		}
	}
}

// TestASessionWhoseOutputIsNotATerminalNeverDecorates wires the gate to the
// session: a buffer is not a terminal, so the display stays off whatever the
// test process's own stdin is.
func TestASessionWhoseOutputIsNotATerminalNeverDecorates(t *testing.T) {
	var output strings.Builder
	session := NewCLI(WithTerminal(&output))
	if session.handler.decorate {
		t.Fatal("a session writing to a buffer turned the document display on")
	}
}
