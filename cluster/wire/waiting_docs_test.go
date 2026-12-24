package wire

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// userPageText is one page of the user documentation with every run of white space as one space,
// so a text the page wraps still matches the text the node sends.
func userPageText(t *testing.T, name string) string {
	t.Helper()
	path, err := repofile.Find("docs/user/" + name)
	if err != nil {
		t.Fatalf("locating docs/user/%s: %v", name, err)
	}
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return strings.Join(strings.Fields(string(page)), " ")
}

// waitingWriteRefusal is the refusal a node sends for a write on a slot that waits for member.
func waitingWriteRefusal(member, database string) string {
	h := &Handoff{cfg: HandoffConfig{Clock: &u33Clock{}}, dbNames: map[uint64]string{u33DB: database}, deadAfter: 8*time.Minute + 40*time.Second}
	return h.waitedRefusalLocked(pairKey{2853, u33DB}, []string{member}, false).Message
}

// TestTheUserPagesQuoteTheWaitForADownMember holds the pages an operator reads during the wait to
// the texts the node sends: the whole refusal under "Restart a node", the start of it in the table
// of refusals, and the status clause beside the steps that read the Catch-up line.
func TestTheUserPagesQuoteTheWaitForADownMember(t *testing.T) {
	refusal := waitingWriteRefusal("n1", "app")
	if page := userPageText(t, "replication.md"); !strings.Contains(page, refusal) {
		t.Errorf("docs/user/replication.md does not quote the refusal of a slot that waits for a down member:\n%s", refusal)
	}

	placeholders := strings.Replace(waitingWriteRefusal("<node>", "<db>"), "slot 2853", "slot <n>", 1)
	start, _, found := strings.Cut(placeholders, ":")
	if !found {
		t.Fatalf("the refusal has no colon to cut a table row at: %s", placeholders)
	}
	if page := userPageText(t, "cluster-add-a-node.md"); !strings.Contains(page, "| `"+start) {
		t.Errorf("docs/user/cluster-add-a-node.md has no row for the refusal that starts: %s", start)
	}

	status := cluster.CatchUpStatus(cluster.CatchUp{Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520_000})
	clause, _, _ := strings.Cut(status, ". ")
	if page := userPageText(t, "compatibility.md"); !strings.Contains(page, clause) {
		t.Errorf("docs/user/compatibility.md does not quote the status clause: %s", clause)
	}
}

// TestTheUserPagesDoNotPromiseALossAtOnce: a write held by one copy is no longer lost the moment
// that copy stops, so the sentences that said so must not come back.
func TestTheUserPagesDoNotPromiseALossAtOnce(t *testing.T) {
	for page, former := range map[string]string{
		"compatibility.md": "it is lost if that copy stops answering before another copy has caught up with it",
		"configuration.md": "a write held by one copy is lost if that copy is stopped first",
	} {
		if strings.Contains(userPageText(t, page), former) {
			t.Errorf("docs/user/%s still says %q: its slots now wait for that copy", page, former)
		}
	}
}
