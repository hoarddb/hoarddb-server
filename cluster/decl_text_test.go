package cluster

import (
	"strings"
	"testing"
)

// TestDeclUnavailableNamesAnUnansweredReadAndTheCheck is BUG-0770: the refusal said the
// slot owner "did not answer" and sent the developer to replace-node, for a read that had
// only waited its turn; and a refusal built from ids left "<slot>" and "<node>" in the text.
// It must say the read did not complete, name the check, and send nobody to replace a node.
func TestDeclUnavailableNamesAnUnansweredReadAndTheCheck(t *testing.T) {
	text := CodeDeclUnavailable.Text(CondDeclUnavailable, map[string]string{"db": "1", "bucket": "3182714196521298707"})
	for _, want := range []string{"'nodes'", "'status'", "Serving: ok", "busy", "send the write again"} {
		if !strings.Contains(text, want) {
			t.Errorf("DECL_UNAVAILABLE text lacks %q:\n%s", want, text)
		}
	}
	for _, banned := range []string{"replace-node", "<slot>", "<node>", "is owned by", "state=active serving=ok", "it did not answer, and"} {
		if strings.Contains(text, banned) {
			t.Errorf("DECL_UNAVAILABLE text still has %q:\n%s", banned, text)
		}
	}
}

// TestDeclHolderSilentNamesTheHolderTheSlotAndTheCheck is BUG-1042: when the one member that
// holds a bucket document does not answer, the refusal names that member and the slot, says
// nothing was written and gives the check. It keeps what BUG-0770 settled: the holder may only
// be busy, and nobody is sent to replace a node.
func TestDeclHolderSilentNamesTheHolderTheSlotAndTheCheck(t *testing.T) {
	text := CodeDeclUnavailable.Text(CondDeclHolderSilent, map[string]string{
		"what": `the declaration of bucket "users"`, "db": "app", "holder": "n2", "slot": "8124", "cause": "context deadline exceeded",
	})
	for _, want := range []string{
		`cannot read the declaration of bucket "users" in database "app"`, "is stored on n2", "_buckets slot 8124",
		"n2 did not answer", "context deadline exceeded", "busy", "Nothing was written", "Run 'nodes'", "'status' on n2", "Serving: ok", "send the request again",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the text lacks %q:\n%s", want, text)
		}
	}
	for _, banned := range []string{"replace-node", "is down", "<"} {
		if strings.Contains(text, banned) {
			t.Errorf("the text has %q:\n%s", banned, text)
		}
	}
}

// TestDeclOwnerBehindRefusalNamesTheFix: an owner that has not published the asker's version is a
// retryable DECL_UNAVAILABLE that names the owner, the bucket, both versions and the check.
func TestDeclOwnerBehindRefusalNamesTheFix(t *testing.T) {
	text := CodeDeclUnavailable.Text(CondDeclOwnerBehind, map[string]string{
		"owner": "n2", "bucket": "users", "db": "app", "v": "4", "a": "5",
	})
	for _, want := range []string{
		`n2 stores the declaration of bucket "users" in database "app"`, "has applied schema version 4", "this node is at 5",
		"Nothing was read or changed", "Send the request again", "retries DECL_UNAVAILABLE", "run 'nodes'", "'status' on n2",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the text lacks %q:\n%s", want, text)
		}
	}
	for _, left := range []string{"<owner>", "<bucket>", "<db>", "<v>", "<a>"} {
		if strings.Contains(text, left) {
			t.Errorf("the text leaves %s unfilled:\n%s", left, text)
		}
	}
}
