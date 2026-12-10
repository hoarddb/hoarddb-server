package cli

import (
	"regexp"
	"strings"
	"testing"
)

// The RU-4 acceptance tests of the CLI (RU-4 acceptance tests). The
// session-level test of the statements (a fake RingAPI that records UpgradeStatus and Finalize) is
// written with the driver call it needs, in the CLI step: ring.Client has neither method in the
// pinned hoarddb-go.

// ru4Release names the releases of the level numbers the tests use.
func ru4Release(level uint8) string {
	if level == 7 {
		return "1.3"
	}
	return ""
}

// TestTheGrammarParsesStatusUpgradeAndFinalize: the three statements of ru4-note.md D1 parse to the
// verbs the form table names, 'finalize to <n>' carries n as a number, and a target that is no
// number, or none, is refused by the parser. Against: no form (every line below refuses today).
func TestTheGrammarParsesStatusUpgradeAndFinalize(t *testing.T) {
	for _, tc := range []struct {
		text, verb string
	}{
		{"status upgrade", "status upgrade"},
		{"finalize to 8", "finalize to"},
	} {
		st, err := Parse(tc.text, "app")
		if err != nil {
			t.Errorf("%q does not parse: %v", tc.text, err)
			continue
		}
		if st.Verb != tc.verb {
			t.Errorf("%q parses as verb %q, want %q", tc.text, st.Verb, tc.verb)
		}
	}
	if st, err := Parse("finalize to 8", "app"); err == nil {
		if arg, ok := st.Arg("version"); !ok || arg.Kind != ArgInt || arg.Int != 8 {
			t.Errorf("'finalize to 8' carries %+v as its version, want the number 8", arg)
		}
	}
	for _, text := range []string{"finalize", "finalize to", "finalize to eight", "finalize 8", "status upgrade now", "finalize to 8 9"} {
		if _, err := Parse(text, "app"); err == nil {
			t.Errorf("%q parsed, and it is no statement", text)
		}
	}
}

// TestTheFixesTheServerQuotesAreDeclared: the texts of F1 to F7 and of the feature refusal quote
// 'status upgrade' and 'finalize to <n>', and TestOneGrammarForEveryQuotedFix reads a quoted
// statement only if a form declares it. Against: forms with no Fixes.
func TestTheFixesTheServerQuotesAreDeclared(t *testing.T) {
	for verb, fix := range map[string]string{"status upgrade": "status upgrade", "finalize to": "finalize to <n>"} {
		form, ok := ringFormByVerb(verb)
		if !ok {
			t.Errorf("no form for %q", verb)
			continue
		}
		found := false
		for _, declared := range form.Fixes {
			found = found || declared == fix
		}
		if !found {
			t.Errorf("form %q declares fixes %v, want %q among them", verb, form.Fixes, fix)
		}
	}
}

// TestStatusUpgradePrintsTheReportOfTheNodes: the transcript of ru4-note.md section 5, for a cluster
// with a member that cannot run the next version, one that did not answer and two that can: the
// header names the cluster version with its release and the newest version a member can run, rows
// are not-ready first as the server sent them, the footer counts the ready members and names the
// line to run. Against: no formatter (nil).
func TestStatusUpgradePrintsTheReportOfTheNodes(t *testing.T) {
	view := UpgradeView{ClusterVersion: 7, Next: 8, Ready: 2, Total: 4, Rows: []UpgradeViewRow{
		{ID: "n3", Build: "1.3.4", Min: 7, Max: 7, Reason: "runs versions up to 7"},
		{ID: "n4", Reason: "did not answer (connection refused)"},
		{ID: "n1", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
		{ID: "n2", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
	}}
	lines := FormatUpgradeStatus(view, ru4Release)
	want := []string{
		`^Cluster version: 7 \(1\.3\)\. Newest version a member can run: 8\.$`,
		`^\s+NODE\s+BUILD\s+VERSIONS\s+READY$`,
		`^\s+n3\s+1\.3\.4\s+7-7\s+no: runs versions up to 7$`,
		`^\s+n4\s+-\s+-\s+no: did not answer \(connection refused\)$`,
		`^\s+n1\s+1\.4\.0\s+7-8\s+yes$`,
		`^\s+n2\s+1\.4\.0\s+7-8\s+yes$`,
		`^2 of 4 members can run version 8\. Version 8 stays off until every member can and you run 'finalize to 8'\.$`,
	}
	if len(lines) != len(want) {
		t.Fatalf("the report has %d lines, want %d:\n%s", len(lines), len(want), strings.Join(lines, "\n"))
	}
	for i, pattern := range want {
		if !regexp.MustCompile(pattern).MatchString(lines[i]) {
			t.Errorf("line %d is %q, want it to match %s", i, lines[i], pattern)
		}
	}

	ready := UpgradeView{ClusterVersion: 7, Next: 8, Ready: 3, Total: 3, Rows: []UpgradeViewRow{
		{ID: "n1", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
		{ID: "n2", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
		{ID: "n3", Build: "1.4.0", Min: 7, Max: 8, Ready: true},
	}}
	if got := FormatUpgradeStatus(ready, ru4Release); len(got) == 0 || got[len(got)-1] != "3 of 3 members can run version 8. Run 'finalize to 8'." {
		t.Errorf("the footer of a cluster that is ready is %q, want the line that finalizes", got)
	}

	nothing := UpgradeView{ClusterVersion: 7, Ready: 0, Total: 3, Common: 7, Rows: []UpgradeViewRow{
		{ID: "n1", Build: "1.3.4", Min: 7, Max: 7}, {ID: "n2", Build: "1.3.4", Min: 7, Max: 7}, {ID: "n3", Build: "1.3.4", Min: 7, Max: 7}}}
	if got := FormatUpgradeStatus(nothing, ru4Release); len(got) != 1 ||
		got[0] != "Cluster version: 7 (1.3). No member runs a build above version 7, so there is nothing to finalize." {
		t.Errorf("a cluster where no build runs above the version prints %q, want the one line that says there is nothing to finalize", got)
	}

	// Members at 7-9, 7-8 and 7-8: the footer judges against the next version (9), so it would say that
	// one member is ready; the common version (8) is what can be finalized now, and the report says so.
	common := UpgradeView{ClusterVersion: 7, Next: 9, Common: 8, Ready: 1, Total: 3, Rows: []UpgradeViewRow{
		{ID: "n2", Build: "1.4.0", Min: 7, Max: 8, Reason: "runs versions up to 8"},
		{ID: "n3", Build: "1.4.0", Min: 7, Max: 8, Reason: "runs versions up to 8"},
		{ID: "n1", Build: "1.4.0", Min: 7, Max: 9, Ready: true},
	}}
	joined := strings.Join(FormatUpgradeStatus(common, ru4Release), "\n")
	if !strings.Contains(joined, "Version 8 can be finalized now: run 'finalize to 8'.") {
		t.Errorf("a report with a common version above the cluster version is\n%s\nwant the line \"Version 8 can be finalized now: run 'finalize to 8'.\"", joined)
	}
	if strings.Contains(strings.Join(FormatUpgradeStatus(view, ru4Release), "\n"), "can be finalized now") {
		t.Error("a report with no common version above the cluster version offers a finalize")
	}

	// Nothing above the version and a member that did not answer: the same header, then the table, and
	// no footer that claims a count of members that can run a version.
	silent := UpgradeView{ClusterVersion: 7, Total: 2, Rows: []UpgradeViewRow{
		{ID: "n2", Reason: "did not answer (connection refused)"}, {ID: "n1", Build: "1.3.4", Min: 7, Max: 7}}}
	lines = FormatUpgradeStatus(silent, ru4Release)
	if len(lines) < 3 || lines[0] != "Cluster version: 7 (1.3). No member runs a build above version 7, so there is nothing to finalize." ||
		!strings.Contains(strings.Join(lines, "\n"), "no: did not answer (connection refused)") {
		t.Errorf("a report with nothing above the version and a silent member prints\n%s\nwant the header and then the table", strings.Join(lines, "\n"))
	}

	omitted := view
	omitted.Omitted = 6
	got := FormatUpgradeStatus(omitted, ru4Release)
	if len(got) < 2 || got[len(got)-2] != "(6 more members not shown)" {
		t.Errorf("a report with 6 rows left out prints %q before its footer, want \"(6 more members not shown)\"", got)
	}
}
