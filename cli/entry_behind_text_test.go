package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestEntryBehindTextsQuoteOnlyCommandsTheCLIParses (BUG-1186): the two texts a node gives when it cannot
// catch up with the cluster's schema quote 'nodes'; a command a text tells the operator to run must be
// one the CLI accepts, and neither text may send the operator to an alter.
func TestEntryBehindTextsQuoteOnlyCommandsTheCLIParses(t *testing.T) {
	args := map[string]string{"node": "n2", "lag": "it is at state_seq 4 and the cluster is at 6", "db": "app", "bucket": "users"}
	for _, cond := range []cluster.Condition{cluster.CondEntryBehindWrite, cluster.CondEntryBehindRead} {
		text := cluster.CodeUnavailable.Text(cond, args)
		matches := quotedCommand.FindAllStringSubmatch(text, -1)
		if len(matches) == 0 {
			t.Errorf("no quoted command found in %q: the pattern no longer matches how the text is written", text)
		}
		for _, match := range matches {
			if _, err := ParseCommand(promptForm(concreteCommand(match[1]))); err != nil && !strings.HasPrefix(err.Error(), "usage:") {
				t.Errorf("the text tells the operator to run %q, which the CLI rejects: %v", match[1], err)
			}
		}
		if strings.Contains(text, "alter bucket") {
			t.Errorf("the text sends the operator to an alter: %s", text)
		}
	}
}

// TestDeclarationAheadAndCommittedTextsQuoteOnlyCommandsTheCLIParses (BUG-1186 dispatch 2): the refusal
// of a header version no declaration has, and the answer of a committed statement the node cannot show
// yet, both quote 'describe bucket <bucket> in <db>', which the CLI must accept. The committed text must
// tell the operator not to run the statement again, and neither may send the operator to an alter.
func TestDeclarationAheadAndCommittedTextsQuoteOnlyCommandsTheCLIParses(t *testing.T) {
	texts := map[string]string{
		"ahead": cluster.CodeSchemaNotCurrent.Text(cluster.CondClientDeclarationAhead, map[string]string{"db": "app", "bucket": "users", "d": "9", "s": "4"}),
		"committed": cluster.CodeUnavailable.Text(cluster.CondCommittedNotShown, map[string]string{
			"statement": "alter", "db": "app", "bucket": "users", "node": "n2", "v": "5"}),
	}
	for name, text := range texts {
		matches := quotedCommand.FindAllStringSubmatch(text, -1)
		if len(matches) != 1 || matches[0][1] != "describe bucket users in app" {
			t.Errorf("%s: want exactly the quoted command 'describe bucket users in app', got %v in %q", name, matches, text)
		}
		for _, match := range matches {
			if _, err := ParseCommand(promptForm(concreteCommand(match[1]))); err != nil {
				t.Errorf("%s: the text tells the operator to run %q, which the CLI rejects: %v", name, match[1], err)
			}
		}
		if strings.Contains(text, "alter bucket") || strings.Contains(text, "<") {
			t.Errorf("%s: the text sends the operator to an alter or leaves a placeholder: %s", name, text)
		}
	}
	for _, want := range []string{"the alter of app.users was committed", "n2 is still publishing schema version 5", "Do not run the statement again"} {
		if !strings.Contains(texts["committed"], want) {
			t.Errorf("the committed text lacks %q: %s", want, texts["committed"])
		}
	}
	for _, want := range []string{"declaration version 9 of app.users", "newer than any the cluster has committed", "version 4 is in force", "Nothing was done"} {
		if !strings.Contains(texts["ahead"], want) {
			t.Errorf("the ahead text lacks %q: %s", want, texts["ahead"])
		}
	}
}
