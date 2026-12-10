package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestBUG1046TheReleasedDriverReadsADescribeNodeWithCatchUp: describe_node gained catch_up
// (BUG-1046), and the CLI and every Go program read the answer through the driver this module
// pins, which was released before the member existed. Its admin reply decode drops a top-level
// member it does not know, so the new answer still decodes and every member it does know is
// intact. The driver cannot hand the member on until it has a field for it: 'status' prints the
// Catch-up line once the pinned driver does.
func TestBUG1046TheReleasedDriverReadsADescribeNodeWithCatchUp(t *testing.T) {
	node := &wire.RingAdminNode{NodeID: "node-b", Version: "devel", UptimeMS: 4000, MemberState: "active", Members: 3, Voters: 3,
		Epoch: 7, Leader: "node-a", DefaultRF: 1, Serving: wire.ServingOK, StateRange: "1-4", ClusterVersion: 4,
		PasswordKey: wire.PasswordKeyHeld, CatchUp: &cluster.CatchUp{PairsBehind: 5383, Checked: true}, Host: &wire.RingAdminHost{CPUs: 4}}
	raw, err := wire.EncodeRingAdminReply(wire.RingAdminReply{Cmd: wire.AdminDescribeNode, Node: node})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := ringwire.DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("the pinned driver refuses a describe_node answer with catch_up: %v", err)
	}
	got := reply.Node
	if got == nil || got.NodeID != "node-b" || got.Serving != ringwire.ServingOK || got.Epoch != 7 || got.Leader != "node-a" ||
		got.PasswordKey != "held" || got.ClusterVersion != 4 || got.Host == nil || got.Host.CPUs != 4 {
		t.Fatalf("the pinned driver read the answer as %+v (host %+v)", got, got.Host)
	}
}

// u1046StatusLines is 'status' on a four-member cluster whose node describes catchUp, split into lines.
func u1046StatusLines(t *testing.T, catchUp *ring.CatchUp) []string {
	t.Helper()
	session, fake := u52Session()
	fake.node, fake.view = c3Cluster()
	fake.node.CatchUp = catchUp
	return strings.Split(strings.TrimRight(c3Run(t, session, "status"), "\n"), "\n")
}

// u1046CatchUpLine is the Catch-up line of those lines, and "" when status printed none.
func u1046CatchUpLine(t *testing.T, catchUp *ring.CatchUp) string {
	t.Helper()
	for _, line := range u1046StatusLines(t, catchUp) {
		if strings.HasPrefix(line, "Catch-up:") {
			return line
		}
	}
	return ""
}

// TestBUG1046StatusSaysNothingWhenTheServerSendsNoCatchUp: a server older than the member sends no
// catch_up, which is "the server did not say", never "caught up": status adds no line rather than
// claim either.
func TestBUG1046StatusSaysNothingWhenTheServerSendsNoCatchUp(t *testing.T) {
	if line := u1046CatchUpLine(t, nil); line != "" {
		t.Errorf("status printed %q for a server that sends no catch_up", line)
	}
}

// TestBUG1046StatusNamesThePairsBehind: acceptance 1: a member that restarted with its copies behind
// says how many, that stopping another node is not safe yet, and to run status again (rule 3: the
// thing, then the exact command that shows it done).
func TestBUG1046StatusNamesThePairsBehind(t *testing.T) {
	catchUp := &ring.CatchUp{PairsBehind: 5383, Held: 2, Seeding: 1, Checked: true}
	want := "Catch-up: 5383 pairs of this node's copies are behind their owners; " +
		"2 pairs this node owns are held until it has caught up to their copies; " +
		"1 pair is still being copied to this node (run 'status seeding'). " +
		"Stopping another node now can lose writes acknowledged with one copy; " +
		"wait until this reads 0 pairs behind (run 'status' again)"
	if got := u1046CatchUpLine(t, catchUp); got != want {
		t.Errorf("status catch-up line:\n got  %q\n want %q", got, want)
	}
}

// TestBUG1046StatusSaysTheCopiesWereNotCheckedYet: a member that has not looked at its copies since
// it started has nothing to count, and three zeros are not "caught up": the line says so instead.
func TestBUG1046StatusSaysTheCopiesWereNotCheckedYet(t *testing.T) {
	want := "Catch-up: this node has not checked its copies since it started. " +
		"Stopping another node now can lose writes acknowledged with one copy; " +
		"wait until this reads 0 pairs behind (run 'status' again)"
	if got := u1046CatchUpLine(t, &ring.CatchUp{}); got != want {
		t.Errorf("status catch-up line:\n got  %q\n want %q", got, want)
	}
}

// TestBUG1046StatusSaysCaughtUp: acceptance 2: a member that has checked and has nothing behind says
// 0 pairs behind with no warning, so the operator can stop the next node.
func TestBUG1046StatusSaysCaughtUp(t *testing.T) {
	if got := u1046CatchUpLine(t, &ring.CatchUp{Checked: true}); got != "Catch-up: 0 pairs behind" {
		t.Errorf("status catch-up line: %q", got)
	}
}

// TestBUG1046StatusPrintsCatchUpUnderServing: the line qualifies Serving "ok", which stays ok while
// the copies are behind, so it must sit with it rather than at the end of the answer.
func TestBUG1046StatusPrintsCatchUpUnderServing(t *testing.T) {
	lines := u1046StatusLines(t, &ring.CatchUp{PairsBehind: 1, Checked: true})
	for i, line := range lines {
		if !strings.HasPrefix(line, "Serving:") {
			continue
		}
		if i+1 >= len(lines) || !strings.HasPrefix(lines[i+1], "Catch-up:") {
			t.Fatalf("the Catch-up line does not follow Serving:\n%s", strings.Join(lines, "\n"))
		}
		return
	}
	t.Fatalf("status printed no Serving line:\n%s", strings.Join(lines, "\n"))
}
