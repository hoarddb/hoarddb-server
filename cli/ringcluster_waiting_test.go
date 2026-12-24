package cli

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// waitingNodeFake is the real CLI's view of a node that waits: the pinned driver returns catch_up
// without the waiting members, while the in-repo describe_node read carries them.
type waitingNodeFake struct {
	*u52Fake
	waiting        cluster.CatchUp
	hasWaiting     bool
	oldWaitingRead int
	statusReads    int
}

func (f *waitingNodeFake) DescribeNodeWaiting(context.Context) (cluster.CatchUp, bool, error) {
	f.oldWaitingRead++
	return f.waiting, f.hasWaiting, nil
}

func (f *waitingNodeFake) DescribeNodeWithWaiting(context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error) {
	f.statusReads++
	return f.node, f.waiting, f.hasWaiting, nil
}

// TestStatusNamesTheMemberAPairWaitsForThroughTheCLI: the status text and --json carry text G: the
// member, the time left and the waiting count, not the old held-until-caught-up clause; a driver
// that falls back to its own catch_up still sees the waiting pairs in held and is never told the
// node is caught up.
func TestStatusNamesTheMemberAPairWaitsForThroughTheCLI(t *testing.T) {
	fake := &waitingNodeFake{u52Fake: newU52Fake(), hasWaiting: true,
		waiting: cluster.CatchUp{Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000}}
	fake.node, fake.view = c3Cluster()
	fake.node.CatchUp = &ring.CatchUp{Held: 1357, Checked: true}
	session := NewRingSession(fake)
	output, err := session.Execute(context.Background(), "status")
	if err != nil {
		t.Fatalf("status on a waiting node: %v", err)
	}
	text := strings.Join(output.Lines, "\n")
	want := "1357 pairs this node owns wait for n1, which is down: they open when n1 is back, or without it in 8m40s"
	if !strings.Contains(text, want) {
		t.Fatalf("status on a waiting node:\n%s\nwant it to contain %q", text, want)
	}
	if strings.Contains(text, "held until it has caught up") {
		t.Fatalf("status counts the waiting pairs in the held clause:\n%s", text)
	}
	catchUp, ok := output.Result["catch_up"].(map[string]any)
	if !ok {
		t.Fatalf("status result has no catch_up map: %v", output.Result)
	}
	if catchUp["waiting"] != int64(1357) || catchUp["waiting_for"] != "n1" || catchUp["waiting_left_ms"] != int64(520000) {
		t.Fatalf("status JSON catch_up = %v, want waiting 1357 for n1 with 520000 ms left", catchUp)
	}
	if catchUp["caught_up"] != false {
		t.Fatalf("status JSON catch_up = %v: a waiting node is not caught up", catchUp)
	}

	// Guard: a reader with only the pinned driver's four catch_up members still sees the waiting
	// pairs in held (the server writes them there too), so status warns rather than claiming the
	// node is caught up.
	driverOnly := newU52Fake()
	driverOnly.node, driverOnly.view = c3Cluster()
	driverOnly.node.CatchUp = &ring.CatchUp{Held: 1357, Checked: true}
	fallback, err := NewRingSession(driverOnly).Execute(context.Background(), "status")
	if err != nil {
		t.Fatal(err)
	}
	fallbackText := strings.Join(fallback.Lines, "\n")
	if strings.Contains(fallbackText, "Catch-up: 0 pairs behind") || !strings.Contains(fallbackText, "1357 pairs this node owns are held until it has caught up to their copies") {
		t.Fatalf("status with the pinned driver view:\n%s", fallbackText)
	}
	state := &ring.CatchUp{Held: 1357, Checked: true}
	if text := catchUpText(state); !strings.Contains(text, "1357 pairs this node owns are held until it has caught up to their copies") {
		t.Fatalf("catchUpText = %q", text)
	}
	result := statusResult(ring.NodeDescription{NodeID: "node-a", CatchUp: state})
	fallbackCatchUp, ok := result["catch_up"].(map[string]any)
	if !ok || fallbackCatchUp["caught_up"] != false || fallbackCatchUp["held"] != int64(1357) {
		t.Fatalf("statusResult catch_up = %v", result["catch_up"])
	}

	// Two waited members: each count is named under its own member, not the total under the
	// member whose deadline ends first (the test needs its own failing case).
	multi := &waitingNodeFake{u52Fake: newU52Fake(), hasWaiting: true,
		waiting: cluster.CatchUp{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingLeftMS: 300000,
			WaitingMembers: []cluster.WaitingMember{
				{Member: "n2", Pairs: 1, LeftMS: 300000},
				{Member: "n1", Pairs: 1, LeftMS: 600000},
			}}}
	multi.node, multi.view = c3Cluster()
	multi.node.CatchUp = &ring.CatchUp{Held: 2, Checked: true}
	multiOut, err := NewRingSession(multi).Execute(context.Background(), "status")
	if err != nil {
		t.Fatalf("status with two waiting members: %v", err)
	}
	multiText := strings.Join(multiOut.Lines, "\n")
	for _, clause := range []string{
		"1 pair this node owns waits for n2, which is down: it opens when n2 is back, or without it in 5m0s",
		"1 pair this node owns waits for n1, which is down: it opens when n1 is back, or without it in 10m0s",
	} {
		if !strings.Contains(multiText, clause) {
			t.Fatalf("status with two waiting members:\n%s\nwant %q", multiText, clause)
		}
	}
	multiCatchUp, ok := multiOut.Result["catch_up"].(map[string]any)
	if !ok {
		t.Fatalf("status with two waiting members has no catch_up map: %v", multiOut.Result)
	}
	waits, ok := multiCatchUp["waiting_members"].([]map[string]any)
	if !ok || len(waits) != 2 {
		t.Fatalf("status JSON catch_up waiting_members = %v, want two per-member waits", multiCatchUp["waiting_members"])
	}
	if waits[0]["member"] != "n2" || waits[0]["pairs"] != int64(1) || waits[0]["left_ms"] != int64(300000) ||
		waits[1]["member"] != "n1" || waits[1]["pairs"] != int64(1) || waits[1]["left_ms"] != int64(600000) {
		t.Fatalf("status JSON catch_up waiting_members = %v, want n2 one pair in 5m and n1 one pair in 10m", waits)
	}
}

// TestStatusDescribeNodeRefusalNamesTheWait: a describe_node refusal that actually names the
// waiting members says the node waits and gives the next command; a generic canonical-layout
// refusal does not claim a wait it did not check.
func TestStatusDescribeNodeRefusalNamesTheWait(t *testing.T) {
	t.Run("a refusal that names waiting", func(t *testing.T) {
		session, fake := u52Session()
		fake.failures["DescribeNode"] = &ring.Error{Code: ringwire.CodeInvalidArgument,
			Message: "decoding the describe_node reply: a describe_node reply has waiting_for \"n1\" with waiting 0. Write the waiting members only while waiting is above 0"}
		_, err := session.Execute(context.Background(), "status")
		if err == nil {
			t.Fatal("status succeeded on a refused describe_node answer")
		}
		if !strings.Contains(err.Error(), "waits for a down member") || !strings.Contains(err.Error(), "nodes") {
			t.Fatalf("status refusal %q: it must name the wait and the command to list the members", err)
		}
	})
	t.Run("an unrelated waiting refusal names no down member wait", func(t *testing.T) {
		session, fake := u52Session()
		fake.failures["DescribeNode"] = &ring.Error{Code: ringwire.CodeUnavailable,
			Message: "reading catch_up: node n1 was waiting for its state to catch up with the log (applied 3 of 5) when its time ran out, so nothing was changed. Run the command again in a moment: context deadline exceeded"}
		_, err := session.Execute(context.Background(), "status")
		if err == nil {
			t.Fatal("status succeeded on a refused describe_node answer")
		}
		if strings.Contains(err.Error(), "waits for a down member") {
			t.Fatalf("status refusal %q claims the node waits for a down member without checking", err)
		}
		if !strings.Contains(err.Error(), "nodes") {
			t.Fatalf("status refusal %q lacks the command to list the members", err)
		}
	})
	t.Run("a canonical layout refusal names no wait", func(t *testing.T) {
		session, fake := u52Session()
		fake.failures["DescribeNode"] = &ring.Error{Code: ringwire.CodeInvalidArgument,
			Message: "decoding the describe_node reply: a describe_node reply does not have the canonical layout (members in order, none duplicated or extra, the stated types, absent rather than written as a default)"}
		_, err := session.Execute(context.Background(), "status")
		if err == nil {
			t.Fatal("status succeeded on a refused describe_node answer")
		}
		if strings.Contains(err.Error(), "waits for a down member") {
			t.Fatalf("status refusal %q claims the node waits for a down member without checking", err)
		}
		if !strings.Contains(err.Error(), "nodes") {
			t.Fatalf("status refusal %q lacks the command to list the members", err)
		}
	})
}

// waitingRefusalFake makes the in-repo describe_node reader fail while the driver fails too.
type waitingRefusalFake struct {
	*u52Fake
	waitErr error
}

func (f *waitingRefusalFake) DescribeNodeWithWaiting(context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error) {
	return ring.NodeDescription{}, cluster.CatchUp{}, false, f.waitErr
}

// TestStatusDoesNotTreatAnUnrelatedWaitingFailureAsWaitingMembers: when the in-repo reader
// fails for another reason and the driver fails too, status must not claim the node waits for a
// down member just because the error says "waiting" or names catch_up.
func TestStatusDoesNotTreatAnUnrelatedWaitingFailureAsWaitingMembers(t *testing.T) {
	fake := &waitingRefusalFake{u52Fake: newU52Fake(), waitErr: &ring.Error{Code: ringwire.CodeUnavailable,
		Message: "reading catch_up: node n1 was waiting for its state to catch up with the log (applied 3 of 5) when its time ran out, so nothing was changed. Run the command again in a moment: context deadline exceeded"}}
	fake.failures["DescribeNode"] = &ring.Error{Code: ringwire.CodeUnavailable, Message: "driver fallback failed: reading catch_up while the node was waiting for its state to catch up with the log: context deadline exceeded"}
	_, err := NewRingSession(fake).Execute(context.Background(), "status")
	if err == nil {
		t.Fatal("status succeeded when both describe_node reads failed")
	}
	if strings.Contains(err.Error(), "waits for a down member") {
		t.Fatalf("status refusal %q claims the node waits for a down member without checking", err)
	}
	if !strings.Contains(err.Error(), "does not answer describe_node") {
		t.Fatalf("status refusal %q did not report the generic describe_node failure", err)
	}
}

// TestStatusReadsDescribeNodeOnce: status reads the node and its waiting members in one
// describe_node request through the in-repo reader, never mixing facts from a driver request and
// a second waiting request.
func TestStatusReadsDescribeNodeOnce(t *testing.T) {
	fake := &waitingNodeFake{u52Fake: newU52Fake(), hasWaiting: true,
		waiting: cluster.CatchUp{Checked: true, Waiting: 2, WaitingFor: "n1", WaitingLeftMS: 520000}}
	fake.node, fake.view = c3Cluster()
	if _, err := NewRingSession(fake).Execute(context.Background(), "status"); err != nil {
		t.Fatalf("status: %v", err)
	}
	if fake.statusReads != 1 || fake.oldWaitingRead != 0 {
		t.Fatalf("status read describe_node through the waiting path %d times and the old waiting reader %d times, want 1 and 0", fake.statusReads, fake.oldWaitingRead)
	}
	for _, call := range fake.calls {
		if call == "DescribeNode" {
			t.Fatalf("status also called the driver's DescribeNode: %v", fake.calls)
		}
	}
}

// absentWaitingReaderFake models a session whose in-repo waiting reader is absent: that path
// reports no catch_up and no node facts, while the driver still has the node's facts.
type absentWaitingReaderFake struct {
	*u52Fake
}

func (f *absentWaitingReaderFake) DescribeNodeWithWaiting(context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error) {
	return ring.NodeDescription{}, cluster.CatchUp{}, false, nil
}

// TestStatusFallsBackToTheDriverWhenTheWaitingReaderIsAbsent: when the in-repo reader reports
// no node facts, status must use the driver's describe_node instead of printing an empty node.
func TestStatusFallsBackToTheDriverWhenTheWaitingReaderIsAbsent(t *testing.T) {
	fake := &absentWaitingReaderFake{u52Fake: newU52Fake()}
	fake.node, fake.view = c3Cluster()
	fake.node.CatchUp = &ring.CatchUp{Held: 1357, Checked: true}
	output, err := NewRingSession(fake).Execute(context.Background(), "status")
	if err != nil {
		t.Fatalf("status with the waiting reader absent: %v", err)
	}
	text := strings.Join(output.Lines, "\n")
	if !strings.Contains(text, "node-a (active)") {
		t.Fatalf("status with the waiting reader absent printed no driver node facts:\n%s", text)
	}
	if !strings.Contains(text, "1357 pairs this node owns are held until it has caught up to their copies") {
		t.Fatalf("status with the waiting reader absent dropped the driver catch_up:\n%s", text)
	}
}

// TestStatusWithNoDriverClientRefusesInsteadOfPrintingAnEmptyNode: NewRingAPI without a client
// has neither reader nor driver; status must refuse, not print an empty node.
func TestStatusWithNoDriverClientRefusesInsteadOfPrintingAnEmptyNode(t *testing.T) {
	_, err := NewRingSession(NewRingAPI(nil)).Execute(context.Background(), "status")
	if err == nil {
		t.Fatal("status with no driver client printed an empty node")
	}
	if !strings.Contains(err.Error(), "does not answer describe_node") {
		t.Fatalf("status refusal %q did not report the missing describe_node answer", err)
	}
}

// TestStatusNamesEveryMemberPairsWaitForThroughTheCLI: two pairs waiting for two down members
// show each member with its own count, not the total under the member whose deadline ends first.
func TestStatusNamesEveryMemberPairsWaitForThroughTheCLI(t *testing.T) {
	fake := &waitingNodeFake{u52Fake: newU52Fake(), hasWaiting: true,
		waiting: cluster.CatchUp{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingLeftMS: 300000,
			WaitingMembers: []cluster.WaitingMember{
				{Member: "n2", Pairs: 1, LeftMS: 300000},
				{Member: "n1", Pairs: 1, LeftMS: 600000},
			}}}
	fake.node, fake.view = c3Cluster()
	fake.node.CatchUp = &ring.CatchUp{Held: 2, Checked: true}
	output, err := NewRingSession(fake).Execute(context.Background(), "status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	text := strings.Join(output.Lines, "\n")
	for _, want := range []string{
		"1 pair this node owns waits for n2, which is down: it opens when n2 is back, or without it in 5m0s",
		"1 pair this node owns waits for n1, which is down: it opens when n1 is back, or without it in 10m0s",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("status with two waiting members:\n%s\nwant %q", text, want)
		}
	}
	if strings.Contains(text, "2 pairs this node owns wait for n2") {
		t.Fatalf("status counts both pairs under n2:\n%s", text)
	}
}
