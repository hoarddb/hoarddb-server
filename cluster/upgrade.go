package cluster

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// This file is the pure part of 'finalize to <n>' and 'status upgrade' (rolling upgrades): which refusal a finalize meets, what the report says and how the state machine's refusals
// are worded for the operator. The node does the asking (cluster/wire); these functions decide.

// MemberReadiness is what one member answered when asked what it can run: the answer of an
// identity ask, or the cause it gave none.
type MemberReadiness struct {
	// ID is the member's node id.
	ID string
	// Cause says why the ask failed, in the caller's words; it is read only when Answered is false.
	Cause    string
	Answered bool
	// Build is the build string the member reported, "" when it sent none.
	Build string
	// Range is the range the member reported.
	Range StateRange
}

// FinalizePlan is a finalize every member can run: the body's from, to and the members the
// readiness check saw. Members lists every committed row, removed ones included, because the
// applier compares the body with the full committed list.
type FinalizePlan struct {
	From, To uint8
	Members  []Member
}

// liveMembers is the members a readiness check asks: every committed row except a removed one,
// which holds nothing and answers nothing.
func liveMembers(state ClusterState) []Member {
	live := make([]Member, 0, len(state.Members))
	for _, member := range state.Members {
		if member.State != MemberRemoved {
			live = append(live, member)
		}
	}
	return live
}

// answerOf finds the answer of the member id; a member with no answer at all counts as one that did
// not answer.
func answerOf(answers []MemberReadiness, id string) MemberReadiness {
	for _, answer := range answers {
		if answer.ID == id {
			return answer
		}
	}
	return MemberReadiness{ID: id, Cause: "no answer was collected"}
}

// holds reports whether the answering member can run version.
func (r MemberReadiness) holds(version uint8) bool {
	return r.Answered && r.Range.Min <= version && version <= r.Range.Max
}

// finalizeF4 is text F4: the cluster already runs the target.
func finalizeF4(version uint8) error {
	return &Error{Code: CodeConflict, Message: fmt.Sprintf("the cluster already runs version %d; nothing to finalize. 'status upgrade' shows what each member can run.", version)}
}

// finalizeF1 is text F1: a member's range does not hold the target. others is the count of the other
// members that are not ready.
func finalizeF1(id, build string, rng StateRange, to uint8, others int) error {
	runs := fmt.Sprintf("node %s runs build %s, which supports cluster versions %d to %d", id, build, rng.Min, rng.Max)
	if build == "" {
		runs = fmt.Sprintf("node %s supports cluster versions %d to %d", id, rng.Min, rng.Max)
	}
	fix := fmt.Sprintf("a build whose state_range includes %d", to)
	if release := ReleaseOf(to); release != "" {
		fix = release + " or later"
	}
	return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
		"cannot finalize to version %d: %s. Upgrade %s to %s (hoarddb-server -v on it prints state_range), then run 'finalize to %d' again. 'status upgrade' lists every member.%s",
		to, runs, id, fix, to, othersSentence(others))}
}

// othersSentence is the last sentence of F1 and F2: how many other members are not ready.
func othersSentence(others int) string {
	switch others {
	case 0:
		return ""
	case 1:
		return " 1 other member is not ready either."
	default:
		return fmt.Sprintf(" %d other members are not ready either.", others)
	}
}

// finalizeF3 is text F3: a member is joining or leaving.
func finalizeF3(id string, state MemberState, to uint8) error {
	if state == MemberJoining {
		return &Error{Code: CodeConflict, Message: fmt.Sprintf(
			"cannot finalize while node %s is joining. Wait until 'nodes' shows it active, then run 'finalize to %d' again. If the join was abandoned, finish it with 'replace-node %s --with %s@<addr>'.",
			id, to, id, id)}
	}
	return &Error{Code: CodeConflict, Message: fmt.Sprintf(
		"cannot finalize while node %s is leaving. Wait until 'nodes' no longer shows it leaving, then run 'finalize to %d' again.", id, to)}
}

// PlanFinalize judges a finalize to to against the committed state and the members' answers, and
// returns the plan or the first refusal F4, F3, F5, F2 or F1 (the texts below), in that
// order. Removed members are not judged.
func PlanFinalize(state ClusterState, answers []MemberReadiness, to uint8) (FinalizePlan, error) {
	from := state.ClusterVersion
	if to <= from {
		return FinalizePlan{}, finalizeF4(from)
	}
	for _, member := range state.Members {
		if member.State == MemberJoining || member.State == MemberLeaving {
			return FinalizePlan{}, finalizeF3(member.ID, member.State, to)
		}
	}
	live := liveMembers(state)
	allAnswered := true
	var highest, lowest uint8
	lowest = 255
	for _, member := range live {
		answer := answerOf(answers, member.ID)
		if !answer.Answered {
			allAnswered = false
			continue
		}
		highest = max(highest, answer.Range.Max)
		lowest = min(lowest, answer.Range.Max)
	}
	if allAnswered && len(live) > 0 && to > highest {
		return FinalizePlan{}, finalizeF5(from, to, lowest, highest)
	}
	var blockers []MemberReadiness
	for _, member := range live {
		if answer := answerOf(answers, member.ID); !answer.holds(to) {
			blockers = append(blockers, answer)
		}
	}
	if len(blockers) > 0 {
		first, others := blockers[0], len(blockers)-1
		if !first.Answered {
			return FinalizePlan{}, &Error{Code: CodeUnavailable, Message: fmt.Sprintf(
				"cannot finalize to version %d: node %s did not answer (%s), so the cluster cannot tell whether it can run version %d, "+
					"and once the cluster moves a node that cannot is refused by every member. Start %s or fix the network to it, check it with 'status upgrade', "+
					"then run 'finalize to %d' again. If it is gone for good, bring it back under its own id with 'replace-node %s --with %s@<addr>'.%s",
				to, first.ID, first.Cause, to, first.ID, to, first.ID, first.ID, othersSentence(others))}
		}
		return FinalizePlan{}, finalizeF1(first.ID, first.Build, first.Range, to, others)
	}
	return FinalizePlan{From: from, To: to, Members: slices.Clone(state.Members)}, nil
}

// finalizeF5 is text F5: every member answered and the target is above what any of them runs.
// common is the lowest Max, highest the highest.
func finalizeF5(from, to, common, highest uint8) error {
	var tail string
	switch {
	case highest <= from:
		tail = fmt.Sprintf("no member runs a build above version %d, so there is nothing to finalize.", from)
	case common <= from:
		tail = fmt.Sprintf("the highest version every member can run is %d, so nothing can be finalized until the members on older builds are upgraded. Run 'status upgrade' to see which.", from)
	default:
		tail = fmt.Sprintf("the highest version every member can run is %d. Run 'status upgrade', then 'finalize to %d'.", common, common)
	}
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("cannot finalize to version %d: the cluster runs version %d, and %s", to, from, tail)}
}

// UpgradeStatusRows is the most rows one upgrade_status reply carries.
const UpgradeStatusRows = 64

// UpgradeRow is one member of an upgrade report.
type UpgradeRow struct {
	ID, Build string
	Min, Max  uint8
	Answered  bool
	Ready     bool
	// Reason says why the member is not ready, "" when it is.
	Reason string
}

// UpgradeReport is what 'status upgrade' shows: not-ready rows first, at most UpgradeStatusRows.
type UpgradeReport struct {
	// ClusterVersion is the committed version; Next the highest Max an answering member reports when
	// it is above ClusterVersion, else 0; Common the lowest Max when every member answered, else 0.
	ClusterVersion, Next, Common uint8
	Rows                         []UpgradeRow
	// Omitted is the rows left out of Rows; Ready and Total count every member.
	Omitted, Ready, Total int
}

// BuildUpgradeReport is the report of the members' answers against the committed state. A removed
// member is not asked, counted or shown.
func BuildUpgradeReport(state ClusterState, answers []MemberReadiness) UpgradeReport {
	report := UpgradeReport{ClusterVersion: state.ClusterVersion}
	live := liveMembers(state)
	allAnswered := len(live) > 0
	lowest := uint8(255)
	for _, member := range live {
		answer := answerOf(answers, member.ID)
		if !answer.Answered {
			allAnswered = false
			continue
		}
		if answer.Range.Max > report.Next {
			report.Next = answer.Range.Max
		}
		lowest = min(lowest, answer.Range.Max)
	}
	if report.Next <= report.ClusterVersion {
		report.Next = 0
	}
	if allAnswered {
		report.Common = lowest
	}
	judged := report.Next
	if judged == 0 {
		judged = report.ClusterVersion
	}
	var notReady, ready []UpgradeRow
	for _, member := range live {
		answer := answerOf(answers, member.ID)
		row := UpgradeRow{ID: member.ID}
		switch {
		case !answer.Answered:
			row.Reason = "did not answer (" + answer.Cause + ")"
		default:
			row.Build, row.Min, row.Max, row.Answered = answer.Build, answer.Range.Min, answer.Range.Max, true
			switch {
			case answer.Range.Max < judged:
				row.Reason = fmt.Sprintf("runs versions up to %d", answer.Range.Max)
			case answer.Range.Min > judged:
				row.Reason = fmt.Sprintf("needs version %d or later", answer.Range.Min)
			default:
				row.Ready = true
			}
		}
		if row.Ready {
			ready = append(ready, row)
		} else {
			notReady = append(notReady, row)
		}
	}
	report.Total, report.Ready = len(live), len(ready)
	report.Rows = append(notReady, ready...)
	if len(report.Rows) > UpgradeStatusRows {
		report.Omitted = len(report.Rows) - UpgradeStatusRows
		report.Rows = report.Rows[:UpgradeStatusRows]
	}
	return report
}

// FinalizeAttempt is what a proposer knows when the state machine refuses its finalize: the body it
// sent, the version the cluster holds now, and the node and build that would stop at refusal 3.
type FinalizeAttempt struct {
	From, To, Current uint8
	Self, SelfBuild   string
}

// Prefixes of the applier's refusals that MapFinalizeRefusal tells apart (applySetClusterVersion).
const (
	refusalMovedPrefix   = "the cluster runs version "
	refusalMembersPrefix = "the members changed since finalize checked them ("
)

// MapFinalizeRefusal turns the state machine's refusal of a finalize into the operator's text F1,
// F3, F4 or F6 (never a text that ends in an exit code), and returns any other error as it is.
func MapFinalizeRefusal(err error, attempt FinalizeAttempt) error {
	var past *ClusterVersionError
	if errors.As(err, &past) {
		return finalizeF1(attempt.Self, attempt.SelfBuild, past.Range, attempt.To, 0)
	}
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != CodeConflict {
		return err
	}
	switch message := refusal.Message; {
	case strings.HasPrefix(message, refusalMovedPrefix):
		if attempt.Current >= attempt.To {
			return finalizeF4(attempt.Current)
		}
		return &Error{Code: CodeConflict, Message: fmt.Sprintf(
			"the cluster moved to version %d while finalize checked it, so nothing was committed. Run 'status upgrade', then 'finalize to %d' again.", attempt.Current, attempt.To)}
	case strings.HasPrefix(message, refusalMembersPrefix):
		what := strings.TrimSuffix(strings.TrimPrefix(message, refusalMembersPrefix), ")")
		return &Error{Code: CodeConflict, Message: fmt.Sprintf(
			"the members changed while finalize checked them (%s), so nothing was committed. Run 'status upgrade', then 'finalize to %d' again.", what, attempt.To)}
	}
	if id, state, ok := memberInTransition(refusal.Message); ok {
		return finalizeF3(id, state, attempt.To)
	}
	return err
}

// memberInTransition reads the applier's "node <id> is joining" or "... leaving" refusal.
func memberInTransition(message string) (string, MemberState, bool) {
	rest, ok := strings.CutPrefix(message, "node ")
	if !ok {
		return "", 0, false
	}
	if id, found := strings.CutSuffix(rest, " is "+MemberJoining.String()); found {
		return id, MemberJoining, true
	}
	if id, found := strings.CutSuffix(rest, " is "+MemberLeaving.String()); found {
		return id, MemberLeaving, true
	}
	return "", 0, false
}

// FinalizeUndecided is text F7: the finalize was sent and its outcome is not known.
func FinalizeUndecided(from, to uint8) error {
	return &Error{Code: CodeUnavailable, Message: fmt.Sprintf(
		"finalize to version %d was sent, but the leader changed before this node saw it commit, so it may or may not have. "+
			"Run 'status' to read the cluster version: if it still says %d, run 'finalize to %d' again; repeating it is safe.", to, from, to)}
}
