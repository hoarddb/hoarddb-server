package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

func (f *u52Fake) UpgradeStatus(context.Context) (ring.UpgradeReport, error) {
	if err := f.fail("UpgradeStatus"); err != nil {
		return ring.UpgradeReport{}, err
	}
	return f.upgrade, nil
}

func (f *u52Fake) Finalize(_ context.Context, to int) (ring.MembershipResult, error) {
	err := f.fail("Finalize")
	f.calls = append(f.calls, fmt.Sprintf("finalize %d", to))
	if err != nil {
		return ring.MembershipResult{}, err
	}
	return f.finalized, nil
}

// TestStatusUpgradeAndFinalizeRunThroughTheSession: the two statements reach the driver with the
// right arguments, the status prints the table and counts of the report (the wire carries no totals,
// so they are the rows plus the omitted ones), and a finalize prints the server's line and then that
// it cannot be undone. A target outside 1 to 255 is refused before any request.
func TestStatusUpgradeAndFinalizeRunThroughTheSession(t *testing.T) {
	session, fake := u52Session()
	fake.upgrade = ring.UpgradeReport{ClusterVersion: 7, NextVersion: 8, Omitted: 3, Ready: 4, Total: 4, Rows: []ring.UpgradeRow{{Node: "n1", Build: "1.4.0", Min: 7, Max: 8, Ready: true}}}
	fake.finalized = ring.MembershipResult{Epoch: 2, StateSeq: 40, Result: "the cluster now runs version 8."}
	out, err := u52Run(session, "status upgrade")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "4 of 4 members can run version 8. Run 'finalize to 8'.") || !strings.Contains(out, "(3 more members not shown)") {
		t.Errorf("status upgrade printed\n%s", out)
	}
	out, err = u52Run(session, "finalize to 8")
	if err != nil {
		t.Fatal(err)
	}
	if want := "OK  the cluster now runs version 8.\n" + finalizeIsPermanent + "\n"; out != want {
		t.Errorf("finalize printed %q, want %q", out, want)
	}
	if got := fake.calls[len(fake.calls)-1]; got != "finalize 8" {
		t.Errorf("the driver was asked %q, want \"finalize 8\"", got)
	}
	before := len(fake.calls)
	for _, text := range []string{"finalize to 0", "finalize to 256"} {
		if _, err := u52Run(session, text); err == nil || !strings.Contains(err.Error(), "1 to 255") {
			t.Errorf("%q gave %v, want a refusal naming 1 to 255", text, err)
		}
	}
	if len(fake.calls) != before {
		t.Errorf("a target out of range was sent: %v", fake.calls[before:])
	}
}

// TestANodeThatDoesNotKnowTheUpgradeStatementsIsNamedOlder: D13, for these two statements only.
func TestANodeThatDoesNotKnowTheUpgradeStatementsIsNamedOlder(t *testing.T) {
	session, fake := u52Session()
	old := &ring.Error{Code: ringwire.CodeInvalidArgument, Message: `cmd "finalize" is not an admin command. Send one of create_database`}
	fake.failures = map[string]error{"UpgradeStatus": old, "Finalize": old}
	for _, tc := range []struct{ statement, quoted string }{{"status upgrade", "status upgrade"}, {"finalize to 8", "finalize to 8"}} {
		_, err := u52Run(session, tc.statement)
		want := "this node does not know the statement '" + tc.quoted + "': it runs a build older than this CLI. Upgrade the node to this CLI's release, then run it again."
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q gave %v, want %q", tc.statement, err, want)
		}
	}
	fake.failures = map[string]error{"Finalize": errors.New("boom")}
	if _, err := u52Run(session, "finalize to 8"); err == nil || strings.Contains(err.Error(), "older than this CLI") {
		t.Errorf("an unrelated failure was worded as an old node: %v", err)
	}
}

// TestStatusUpgradeCountsEveryMemberWhenRowsAreOmitted: 70 members, 2 not ready, 64 rows shown (the two
// not-ready ones first). The counts come from the node, so the line says 68 of 70 and not the 62 a count
// of the shown rows would give.
func TestStatusUpgradeCountsEveryMemberWhenRowsAreOmitted(t *testing.T) {
	session, fake := u52Session()
	report := ring.UpgradeReport{ClusterVersion: 7, NextVersion: 8, Omitted: 6, Ready: 68, Total: 70}
	for i := range 64 {
		report.Rows = append(report.Rows, ring.UpgradeRow{Node: fmt.Sprintf("n%02d", i), Build: "1.4.0", Min: 7, Max: 8, Ready: i >= 2})
	}
	fake.upgrade = report
	out, err := u52Run(session, "status upgrade")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "68 of 70 members can run version 8. Version 8 stays off until every member can") || !strings.Contains(out, "(6 more members not shown)") {
		t.Errorf("status upgrade printed\n%s", out)
	}
}
