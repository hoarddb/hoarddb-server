package cli

import (
	"strings"
	"testing"
)

// The CLI's batch statement (batch-request spec §8.3, T-D3).

func TestParseBatchSplitsStatements(t *testing.T) {
	cmd, err := ParseCommand(`batch {
  db.User_7["7"].Posts.put("p-1001", {text: "a; b", tags: ["x", "y"]});
  db.User_42["42"].Feed.push({author: "7"});
  db.User_7.update("7", {$inc: {posts_n: 1}})
}`)
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Method != "batch" || len(cmd.Args) != 3 {
		t.Fatalf("parsed %+v; want a batch of 3 statements", cmd)
	}
	if !strings.Contains(cmd.Args[0], `"a; b"`) {
		t.Errorf("a semicolon inside a string split the statement: %q", cmd.Args[0])
	}
	if _, err := ParseCommand("batch{db.User_42[\"42\"].Feed.len()}"); err != nil {
		t.Errorf("batch with no space before the brace: %v", err)
	}
	for _, refused := range []string{"batch { }", "batch", "batch db.X.len()"} {
		if _, err := ParseCommand(refused); err == nil {
			t.Errorf("%q parsed; it carries no statement", refused)
		}
	}
}
