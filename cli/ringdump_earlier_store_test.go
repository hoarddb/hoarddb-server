package cli

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The earlier single-node store is the one the legacy opcodes wrote; a ring node now refuses
// those opcodes (BUG-0950), so a test cannot fill it through the wire. What the dump does with
// what a member reports is pinned here from the report inward; the server side, that the health
// check counts a bucket seeded in that store, is TestHealthCheckCountsTheEarlierStoreBuckets in
// package server.

// TestEarlierStoreLineNamesEveryMemberThatHoldsOrCannotSay: a member with no earlier-store
// bucket adds nothing; one bucket, several buckets and a failed question each add one line and
// make the member a holder.
func TestEarlierStoreLineNamesEveryMemberThatHoldsOrCannotSay(t *testing.T) {
	for _, row := range []struct {
		name    string
		buckets int64
		err     error
		holds   bool
		say     string
	}{
		{"none", 0, nil, false, ""},
		{"one", 1, nil, true, "also holds 1 bucket in its earlier single-node store"},
		{"three", 3, nil, true, "also holds 3 buckets in its earlier single-node store"},
		{"could not ask", 0, errors.New("connection reset"), true, "Could not ask node n1 whether its earlier single-node store holds data (connection reset)"},
	} {
		t.Run(row.name, func(t *testing.T) {
			line, holds := earlierStoreLine("n1", row.buckets, row.err)
			if holds != row.holds {
				t.Fatalf("holds = %v, want %v (line %q)", holds, row.holds, line)
			}
			if !strings.Contains(line, row.say) || (!row.holds && line != "") {
				t.Errorf("line %q, want it to contain %q", line, row.say)
			}
		})
	}
}

// TestEarlierStoreRefusalNamesTheNodesAndTheFlag: the refusal a dump prints says which nodes,
// that dump and restore do not carry the data, and the flag that lets the dump go on.
func TestEarlierStoreRefusalNamesTheNodesAndTheFlag(t *testing.T) {
	line, _ := earlierStoreLine("n1", 1, nil)
	refusal := earlierStoreRefusal([]string{"n1"}, []string{line})
	for _, want := range []string{"Node n1", "also holds 1 bucket in its earlier single-node store", "dump and restore do not carry it", "--" + leaveLegacyStoreFlag} {
		if !strings.Contains(refusal, want) {
			t.Errorf("refusal %q does not contain %q", refusal, want)
		}
	}
}

// TestEarlierStoreNotesAgainstALiveNode: a node that holds no earlier-store bucket adds no
// line; a member whose connection is closed cannot say, and is a holder, so the dump refuses
// rather than assume the store is empty.
func TestEarlierStoreNotesAgainstALiveNode(t *testing.T) {
	session := newGoldenSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := ringclient.Dial(ctx, ringclient.Options{Addr: session.addr, User: "admin", Password: goldenPassword, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	members := &ringMemberSet{members: []ringReadMember{{id: "n1", addr: session.addr, client: client, entry: true}}}
	if lines, holders := earlierStoreNotes(ctx, members); len(lines) != 0 || len(holders) != 0 {
		t.Fatalf("a node with an empty earlier store was noted: %q %q", lines, holders)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	lines, holders := earlierStoreNotes(ctx, members)
	if len(holders) != 1 || holders[0] != "n1" || len(lines) != 1 || !strings.Contains(lines[0], "Could not ask node n1") {
		t.Fatalf("a member that could not answer: lines %q, holders %q", lines, holders)
	}
}
