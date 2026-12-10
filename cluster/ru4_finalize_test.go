package cluster

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The RU-4 acceptance tests of package cluster (RU-4 acceptance tests).
// They run the pure parts of finalize and 'status upgrade': which refusal a finalize meets, what
// the report says, and how the state machine's refusals are worded for the operator. The texts are
// ru4-note.md section 3 (F1 to F7) and the spec's 7.4. No test here calls t.Parallel, because K2 swaps
// the release table.

// ru4Levels is the range of the members cvState builds: they can run 7 to 9.
var ru4Levels = StateRange{Min: 7, Max: 9, Writes: 7}

// ru4Ready is a member that answered with the range lo to hi.
func ru4Ready(id string, lo, hi uint8) MemberReadiness {
	return MemberReadiness{ID: id, Answered: true, Build: "1.3.4", Range: StateRange{Min: lo, Max: hi, Writes: lo}}
}

// ru4Silent is a member whose ask failed with cause.
func ru4Silent(id, cause string) MemberReadiness { return MemberReadiness{ID: id, Cause: cause} }

// ru4Want checks the refusal's code and exact text.
func ru4Want(t *testing.T, err error, code Code, text string) {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) {
		t.Fatalf("want a *cluster.Error %s %q, got %v", code, text, err)
	}
	if refusal.Code != code {
		t.Errorf("the refusal carries %s, want %s", refusal.Code, code)
	}
	if refusal.Message != text {
		t.Errorf("the refusal reads\n  %s\nwant\n  %s", refusal.Message, text)
	}
	if strings.Contains(refusal.Message, "Exit code") {
		t.Errorf("a proposer's refusal ends in a node's stop line: %q", refusal.Message)
	}
}

// TestTheFeatureRefusalQuotesTheFinalizeStatement (K1, D6): once the statements exist, the feature
// refusal of cluster-version spec 7.5 names 'status upgrade' and 'finalize to <L>' (the release-2
// form), so a clause that is off tells the operator the exact line. Against: today's baseline
// sentence, which says only that the cluster must be finalized.
func TestTheFeatureRefusalQuotesTheFinalizeStatement(t *testing.T) {
	err := RequireFeature(7, Feature{Name: "declaring a bucket field of the next release", Level: 8})
	ru4Want(t, err, CodeInvalidArgument, "declaring a bucket field of the next release needs cluster version 8, and this cluster runs version 7, so it is off. "+
		"Every member must run a build that supports version 8 ('status upgrade' shows which do); then run 'finalize to 8'.")
}

// TestThePreviousReleaseRefusalQuotesFinalize (K1, D6): the below-Min text of cluster-version spec
// 4.4 and the handshake text of 7.6 name the statements the build now has. Against: the unquoted
// "finalize the cluster" they carry today.
func TestThePreviousReleaseRefusalQuotesFinalize(t *testing.T) {
	below := (&ClusterVersionError{Version: 7, Range: StateRange{Min: 8, Max: 9, Writes: 8}}).Error()
	for _, want := range []string{"run 'finalize to 8' while every member runs it", "Exit code 70"} {
		if !strings.Contains(below, want) {
			t.Errorf("the below-Min refusal %q does not say %q", below, want)
		}
	}
	handshake := StateRangeRefusal("data", "n4", StateRange{Min: 7, Max: 9, Writes: 7}, StateRange{Min: 8, Max: 9, Writes: 8})
	if want := "('status upgrade', 'finalize to <n>')"; !strings.Contains(handshake, want) {
		t.Errorf("the handshake refusal of a node more than one release newer %q does not say %q", handshake, want)
	}
}

// TestPlanFinalizeRefusesInTheOrderOfTheNote (K2, D4): the first refusal that applies, in the order
// F4, F3, F5, then the first member in id order that is not ready as F1 or F2 with the count of the
// others, and a plan only when every member answered with a range that contains the target. Against:
// readiness checked before the target or the states, or F1 and F2 given in two passes (every
// silent member before any old one).
func TestPlanFinalizeRefusesInTheOrderOfTheNote(t *testing.T) {
	state := cvState(t, 7, ru4Levels)
	joining := cvState(t, 7, ru4Levels)
	joining.Members[1].State = MemberJoining
	leaving := cvState(t, 7, ru4Levels)
	leaving.Members[1].State = MemberLeaving
	const f4 = "the cluster already runs version 7; nothing to finalize. 'status upgrade' shows what each member can run."
	all := func(lo, hi uint8) []MemberReadiness {
		return []MemberReadiness{ru4Ready("n1", lo, hi), ru4Ready("n2", lo, hi), ru4Ready("n3", lo, hi)}
	}
	f1 := func(id, build, fix, others string) string {
		runs := "node " + id + " runs build " + build + ", which supports cluster versions 7 to 7"
		if build == "" {
			runs = "node " + id + " supports cluster versions 7 to 7"
		}
		return "cannot finalize to version 8: " + runs + ". Upgrade " + id + " to " + fix +
			" (hoarddb-server -v on it prints state_range), then run 'finalize to 8' again. 'status upgrade' lists every member." + others
	}
	noRelease := "a build whose state_range includes 8"
	f2 := func(id, cause, others string) string {
		return "cannot finalize to version 8: node " + id + " did not answer (" + cause + "), so the cluster cannot tell whether it can run version 8, " +
			"and once the cluster moves a node that cannot is refused by every member. Start " + id + " or fix the network to it, check it with 'status upgrade', " +
			"then run 'finalize to 8' again. If it is gone for good, bring it back under its own id with 'replace-node " + id + " --with " + id + "@<addr>'." + others
	}
	old3 := all(7, 8)
	old3[2] = ru4Ready("n3", 7, 7)
	older2 := all(7, 8)
	older2[1], older2[2] = ru4Ready("n2", 7, 7), ru4Ready("n3", 7, 7)
	noName := all(7, 8)
	noName[2] = MemberReadiness{ID: "n3", Answered: true, Range: StateRange{Min: 7, Max: 7, Writes: 7}}
	silentFirst := all(7, 8)
	silentFirst[1], silentFirst[2] = ru4Silent("n2", "connection refused"), ru4Ready("n3", 7, 7)
	oldFirst := all(7, 8)
	oldFirst[0], oldFirst[1] = ru4Ready("n1", 7, 7), ru4Silent("n2", "connection refused")

	for _, tc := range []struct {
		name    string
		state   ClusterState
		answers []MemberReadiness
		to      uint8
		code    Code
		text    string
	}{
		// The F4 and F3 rows carry members that would be refused by readiness (a silent one, an old one), so a
		// build that judges readiness before the target or the states gives another text and fails.
		{"a target the cluster already runs", state, silentFirst, 7, CodeConflict, f4},
		{"a target below the version", state, old3, 5, CodeConflict, f4},
		{"a target the cluster runs while a member joins", joining, silentFirst, 7, CodeConflict, f4},
		{"a member that is joining", joining, old3, 8, CodeConflict,
			"cannot finalize while node n2 is joining. Wait until 'nodes' shows it active, then run 'finalize to 8' again. " +
				"If the join was abandoned, finish it with 'replace-node n2 --with n2@<addr>'."},
		{"a member that is leaving", leaving, silentFirst, 8, CodeConflict,
			"cannot finalize while node n2 is leaving. Wait until 'nodes' no longer shows it leaving, then run 'finalize to 8' again."},
		{"a member on an older build", state, old3, 8, CodeClusterMismatch, f1("n3", "1.3.4", noRelease, "")},
		{"two members on older builds", state, older2, 8, CodeClusterMismatch, f1("n2", "1.3.4", noRelease, " 1 other member is not ready either.")},
		{"a member that sent no build name", state, noName, 8, CodeClusterMismatch, f1("n3", "", noRelease, "")},
		{"a silent member before an older one", state, silentFirst, 8, CodeUnavailable, f2("n2", "connection refused", " 1 other member is not ready either.")},
		{"an older member before a silent one", state, oldFirst, 8, CodeClusterMismatch, f1("n1", "1.3.4", noRelease, " 1 other member is not ready either.")},
		{"a target above every build", state, all(7, 9), 12, CodeInvalidArgument,
			"cannot finalize to version 12: the cluster runs version 7, and the highest version every member can run is 9. Run 'status upgrade', then 'finalize to 9'."},
		{"no build above the version", state, all(7, 7), 8, CodeInvalidArgument,
			"cannot finalize to version 8: the cluster runs version 7, and no member runs a build above version 7, so there is nothing to finalize."},
		{"older members hold every version", state, []MemberReadiness{ru4Ready("n1", 7, 9), ru4Ready("n2", 7, 9), ru4Ready("n3", 7, 7)}, 10, CodeInvalidArgument,
			"cannot finalize to version 10: the cluster runs version 7, and the highest version every member can run is 7, so nothing can be finalized until the members on older builds are upgraded. Run 'status upgrade' to see which."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := PlanFinalize(tc.state, tc.answers, tc.to)
			if err == nil {
				t.Fatalf("a finalize to %d was planned (%+v), want the refusal %q", tc.to, plan, tc.text)
			}
			ru4Want(t, err, tc.code, tc.text)
		})
	}

	t.Run("two other members that are not ready are counted in the plural", func(t *testing.T) {
		four := cvState(t, 7, ru4Levels)
		four.Members = append(four.Members, Member{ID: "n4", Incarnation: 1, State: MemberActive})
		answers := []MemberReadiness{ru4Ready("n1", 7, 8), ru4Ready("n2", 7, 7), ru4Ready("n3", 7, 7), ru4Silent("n4", "timed out")}
		_, err := PlanFinalize(four, answers, 8)
		if err == nil {
			t.Fatal("a finalize was planned with three members not ready")
		}
		ru4Want(t, err, CodeClusterMismatch, f1("n2", "1.3.4", noRelease, " 2 other members are not ready either."))
	})

	t.Run("a release the table records is named", func(t *testing.T) {
		saved := stateVersions
		// Level 8 has a row with no release yet; the test names one in a copy of the table.
		stateVersions = slices.Clone(saved)
		for i := range stateVersions {
			if stateVersions[i].Level == 8 {
				stateVersions[i].FirstRelease = "1.4"
			}
		}
		t.Cleanup(func() { stateVersions = saved })
		_, err := PlanFinalize(state, old3, 8)
		if err == nil {
			t.Fatal("a member that cannot run 8 was planned")
		}
		ru4Want(t, err, CodeClusterMismatch, f1("n3", "1.3.4", "1.4 or later", ""))
	})
}

// TestPlanFinalizePlansWhatEveryMemberCanRun (K3): every member answered with a range that holds
// the target, so the plan carries from, to and the members the check saw, and the target may jump
// several versions up to the lowest Max. Against: a plan with the leader's own range only, or a
// target limited to V+1.
func TestPlanFinalizePlansWhatEveryMemberCanRun(t *testing.T) {
	state := cvState(t, 7, ru4Levels)
	answers := []MemberReadiness{ru4Ready("n1", 7, 9), ru4Ready("n2", 7, 8), ru4Ready("n3", 7, 9)}
	plan, err := PlanFinalize(state, answers, 8)
	if err != nil {
		t.Fatalf("a finalize to 8 every member can run was refused: %v", err)
	}
	if plan.From != 7 || plan.To != 8 {
		t.Errorf("the plan moves %d to %d, want 7 to 8", plan.From, plan.To)
	}
	var ids []string
	for _, member := range plan.Members {
		ids = append(ids, fmt.Sprintf("%s@%d", member.ID, member.Incarnation))
	}
	if got := strings.Join(ids, ","); got != "n1@1,n2@1,n3@1" {
		t.Errorf("the plan lists the members %s, want n1@1,n2@1,n3@1", got)
	}
	jump := []MemberReadiness{ru4Ready("n1", 7, 9), ru4Ready("n2", 7, 9), ru4Ready("n3", 7, 9)}
	if plan, err := PlanFinalize(state, jump, 9); err != nil || plan.To != 9 {
		t.Errorf("a finalize from 7 to 9 with every member at 7 to 9 returned %+v, %v, want a plan to 9", plan, err)
	}
	if _, err := PlanFinalize(state, answers, 9); err == nil {
		t.Error("a finalize to 9 was planned while n2 can run only up to 8")
	}
}

// TestAFinalizeRefusedByTheStateMachineIsWordedForTheOperator (K4, B14): the refusals the leader's
// dry run can answer, produced by the real applier, reach the proposer as F4, F6 and F1, never with
// the stop line of a node ("Exit code 70"), which is what refusal 3 carries. Refusal 1 only says the
// cluster moved: it is F4 ("nothing to finalize") only when the cluster now runs the target or
// more, and otherwise tells the operator to check and run the same finalize again (a finalize to 9
// is still possible when the cluster moved from 7 to 8). The proposer's view is never ahead of the
// leader's, so every refusal-1 case has the cluster ahead of the body's from. Against: the error
// passed through, or refusal 1 always F4.
func TestAFinalizeRefusedByTheStateMachineIsWordedForTheOperator(t *testing.T) {
	state := cvState(t, 7, ru4Levels)
	members := state.Members
	f4 := "the cluster already runs version %d; nothing to finalize. 'status upgrade' shows what each member can run."

	// Refusal 1: the cluster moved while the finalize was checked. A proposer that read version 7 and
	// aimed at 9 meets a cluster that now runs 8 (still short of the target), 9 or 10 (the target or past it).
	for _, tc := range []struct {
		name    string
		current uint8
		text    string
	}{
		{"the cluster moved part of the way", 8,
			"the cluster moved to version 8 while finalize checked it, so nothing was committed. Run 'status upgrade', then 'finalize to 9' again."},
		{"the cluster moved to the target", 9, fmt.Sprintf(f4, 9)},
		{"the cluster moved past the target", 10, fmt.Sprintf(f4, 10)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ahead := cvState(t, tc.current, StateRange{Min: 7, Max: 10, Writes: 7})
			_, err := cvTry(&ahead, StateRange{Min: 7, Max: 10, Writes: 7}, CommandSetClusterVersion, SetClusterVersionBody(7, 9, members))
			cvWantRefusal(t, err, CodeConflict, fmt.Sprintf("the cluster runs version %d, not 7", tc.current))
			ru4Want(t, MapFinalizeRefusal(err, FinalizeAttempt{From: 7, To: 9, Current: tc.current}), CodeConflict, tc.text)
		})
	}

	// Refusal 5: a member joined since the check.
	_, err := cvTry(&state, ru4Levels, CommandSetClusterVersion, SetClusterVersionBody(7, 8, members[:2]))
	cvWantRefusal(t, err, CodeConflict, "the members changed since finalize checked them")
	ru4Want(t, MapFinalizeRefusal(err, FinalizeAttempt{From: 7, To: 8, Current: 7}), CodeConflict,
		"the members changed while finalize checked them (node n3 is a member and was not checked), so nothing was committed. Run 'status upgrade', then 'finalize to 8' again.")

	// Refusal 3: the leader's own build cannot run the target.
	builds := StateRange{Min: 7, Max: 7, Writes: 7}
	_, err = cvTry(&state, builds, CommandSetClusterVersion, SetClusterVersionBody(7, 8, members))
	var past *ClusterVersionError
	if !errors.As(err, &past) || !strings.Contains(err.Error(), "Exit code 70") {
		t.Fatalf("SCENARIO NOT REACHED: refusal 3 is %v, want a *ClusterVersionError that ends in the stop line", err)
	}
	ru4Want(t, MapFinalizeRefusal(err, FinalizeAttempt{From: 7, To: 8, Current: 7, Self: "n1", SelfBuild: "1.3.4"}), CodeClusterMismatch,
		"cannot finalize to version 8: node n1 runs build 1.3.4, which supports cluster versions 7 to 7. Upgrade n1 to a build whose state_range includes 8 "+
			"(hoarddb-server -v on it prints state_range), then run 'finalize to 8' again. 'status upgrade' lists every member.")
}

// TestAFinalizeWhoseOutcomeIsUnknownSaysSoAndThatRepeatingIsSafe (K5, F7).
func TestAFinalizeWhoseOutcomeIsUnknownSaysSoAndThatRepeatingIsSafe(t *testing.T) {
	ru4Want(t, FinalizeUndecided(7, 8), CodeUnavailable,
		"finalize to version 8 was sent, but the leader changed before this node saw it commit, so it may or may not have. "+
			"Run 'status' to read the cluster version: if it still says 7, run 'finalize to 8' again; repeating it is safe.")
}

// TestUpgradeReportListsNotReadyFirstAndCountsEveryMember (K6, B9): the next version is the highest
// Max an answering member reports above the version, ready is judged against it, the reasons are
// the words of the note, the common version is known only when every member answered, and the
// counts cover every member. Against: ready judged against the lowest Max, rows in id order, or
// counts over the rows shown.
func TestUpgradeReportListsNotReadyFirstAndCountsEveryMember(t *testing.T) {
	state := cvState(t, 7, ru4Levels)
	report := BuildUpgradeReport(state, []MemberReadiness{ru4Ready("n1", 7, 8), ru4Ready("n2", 7, 8), ru4Silent("n3", "connection refused")})
	if report.ClusterVersion != 7 || report.Next != 8 || report.Common != 0 || report.Ready != 2 || report.Total != 3 || report.Omitted != 0 {
		t.Errorf("the report is %+v, want version 7, next 8, no common version (n3 did not answer), 2 of 3 ready, none omitted", report)
	}
	want := []UpgradeRow{
		{ID: "n3", Reason: "did not answer (connection refused)"},
		{ID: "n1", Build: "1.3.4", Min: 7, Max: 8, Answered: true, Ready: true},
		{ID: "n2", Build: "1.3.4", Min: 7, Max: 8, Answered: true, Ready: true},
	}
	if !slices.Equal(report.Rows, want) {
		t.Errorf("the rows are\n  %+v\nwant\n  %+v", report.Rows, want)
	}

	older := BuildUpgradeReport(state, []MemberReadiness{ru4Ready("n1", 7, 8), ru4Ready("n2", 7, 8), ru4Ready("n3", 7, 7)})
	if older.Common != 7 || older.Next != 8 || older.Ready != 2 {
		t.Errorf("with n3 on an older build the report is %+v, want common 7, next 8, 2 ready", older)
	}
	if len(older.Rows) != 3 || older.Rows[0].ID != "n3" || older.Rows[0].Ready || older.Rows[0].Reason != "runs versions up to 7" {
		t.Errorf("the first row is %+v, want n3, not ready, \"runs versions up to 7\"", older.Rows)
	}

	// Members at 7-9, 7-8 and 7-8: the report is judged against the next version (9), so one member is
	// ready, and the common version (8) is what a finalize can reach now.
	common := BuildUpgradeReport(state, []MemberReadiness{ru4Ready("n1", 7, 9), ru4Ready("n2", 7, 8), ru4Ready("n3", 7, 8)})
	if common.Next != 9 || common.Common != 8 || common.Ready != 1 {
		t.Errorf("with members at 7-9, 7-8 and 7-8 the report is %+v, want next 9, common 8, 1 ready", common)
	}

	level := BuildUpgradeReport(state, []MemberReadiness{ru4Ready("n1", 7, 7), ru4Ready("n2", 7, 7), ru4Ready("n3", 7, 7)})
	if level.Next != 0 || level.Common != 7 {
		t.Errorf("with no build above the version the report is %+v, want next 0 and common 7", level)
	}
}

// TestUpgradeReportCapsTheRowsAndKeepsTheNotReadyOnes (K7, spec finding m7): a cluster of 70
// members shows 64 rows, the not-ready member first, and counts the six left out, while Ready and
// Total still cover all 70. Against: the first 64 rows by id, which would hide the member that blocks.
func TestUpgradeReportCapsTheRowsAndKeepsTheNotReadyOnes(t *testing.T) {
	var state ClusterState
	state.ClusterVersion = 7
	var answers []MemberReadiness
	for i := range 70 {
		id := fmt.Sprintf("m%02d", i)
		state.Members = append(state.Members, Member{ID: id, Incarnation: 1, State: MemberActive})
		if i == 69 {
			answers = append(answers, ru4Silent(id, "timed out"))
			continue
		}
		answers = append(answers, ru4Ready(id, 7, 8))
	}
	report := BuildUpgradeReport(state, answers)
	if len(report.Rows) != UpgradeStatusRows || report.Omitted != 6 || report.Total != 70 || report.Ready != 69 {
		t.Fatalf("the report holds %d rows, omitted %d, total %d, ready %d; want 64, 6, 70, 69", len(report.Rows), report.Omitted, report.Total, report.Ready)
	}
	if report.Rows[0].ID != "m69" || report.Rows[0].Ready {
		t.Errorf("the first row is %+v, want m69, which did not answer", report.Rows[0])
	}
	if report.Rows[1].ID != "m00" {
		t.Errorf("the ready rows start at %s, want m00 (id order)", report.Rows[1].ID)
	}
}

// TestPlanFinalizeAndTheReportSkipRemovedMembers (K8, review finding 4): a member the cluster has
// removed holds nothing and answers nothing, so it is not asked, not counted and not a row; and the
// plan still lists it, because the applier compares the body's members with the committed ones, row
// for row. Against: a readiness set that asks every committed row (the removed one blocks forever,
// F2) or a plan that leaves it out (the applier refuses the finalize as "members changed").
func TestPlanFinalizeAndTheReportSkipRemovedMembers(t *testing.T) {
	state := cvState(t, 7, ru4Levels)
	state.Members[2].State = MemberRemoved
	answers := []MemberReadiness{ru4Ready("n1", 7, 8), ru4Ready("n2", 7, 8)}

	plan, err := PlanFinalize(state, answers, 8)
	if err != nil {
		t.Fatalf("a finalize with every live member ready was refused because of a removed row: %v", err)
	}
	if len(plan.Members) != 3 || plan.Members[2].ID != "n3" {
		t.Errorf("the plan lists %+v, want the three committed rows including the removed n3", plan.Members)
	}
	// The report is read before the applier moves the version: cvTry changes state in place, and a
	// report of a cluster already at 8 has no next version above it.
	report := BuildUpgradeReport(state, answers)
	// The plan is what the real applier takes.
	if _, err := cvTry(&state, ru4Levels, CommandSetClusterVersion, SetClusterVersionBody(plan.From, plan.To, plan.Members)); err != nil {
		t.Errorf("the applier refused the plan: %v", err)
	}
	if report.Total != 2 || report.Ready != 2 || len(report.Rows) != 2 || report.Next != 8 || report.Common != 8 {
		t.Errorf("the report is %+v, want 2 of 2 members (the removed row is not a member of it), next 8, common 8", report)
	}
}
