package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
	"github.com/hoarddb/hoarddb-server/cluster"
)

// UpgradeViewRow is one member row of 'status upgrade'.
type UpgradeViewRow struct {
	ID, Build string
	Min, Max  int32
	Ready     bool
	Reason    string
}

// UpgradeView is what 'status upgrade' prints, in the CLI's own types so the driver's type can
// change without this file moving.
type UpgradeView struct {
	ClusterVersion, Next, Common int32
	Rows                         []UpgradeViewRow
	Omitted, Ready, Total        int32
}

// finalizeIsPermanent is printed after a committed finalize: the one place a user is told, after
// the act, that there is no way back except the copy taken before the upgrade.
const finalizeIsPermanent = "Finalize cannot be undone: the way back is the copy of every data directory you took before the upgrade."

// FormatUpgradeStatus words an upgrade report as the lines 'status upgrade' prints.
func FormatUpgradeStatus(view UpgradeView, releaseOf func(level uint8) string) []string {
	header := "Cluster version: " + clusterVersionText(view.ClusterVersion, releaseOf) + "."
	silent := false
	for _, row := range view.Rows {
		silent = silent || (row.Build == "" && row.Max == 0)
	}
	if view.Next == 0 {
		header += fmt.Sprintf(" No member runs a build above version %d, so there is nothing to finalize.", view.ClusterVersion)
		if !silent {
			return []string{header}
		}
	} else {
		header += fmt.Sprintf(" Newest version a member can run: %d.", view.Next)
	}
	table := [][]string{{"NODE", "BUILD", "VERSIONS", "READY"}}
	for _, row := range view.Rows {
		build, versions := "-", "-"
		if row.Build != "" || row.Max != 0 {
			build, versions = terminalSafe(row.Build), fmt.Sprintf("%d-%d", row.Min, row.Max)
		}
		ready := "yes"
		if !row.Ready {
			ready = "no"
			if row.Reason != "" {
				ready += ": " + terminalSafe(row.Reason)
			}
		}
		table = append(table, []string{terminalSafe(row.ID), build, versions, ready})
	}
	widths := make([]int, 4)
	for _, cells := range table {
		for i, cell := range cells {
			widths[i] = max(widths[i], ringWidth(cell))
		}
	}
	lines := []string{header}
	for _, cells := range table {
		lines = append(lines, strings.TrimRight(fmt.Sprintf("  %-*s  %-*s  %-*s  %s", widths[0], cells[0], widths[1], cells[1], widths[2], cells[2], cells[3]), " "))
	}
	if view.Omitted > 0 {
		lines = append(lines, fmt.Sprintf("(%d more members not shown)", view.Omitted))
	}
	if view.Next == 0 {
		return lines
	}
	if view.Common > view.ClusterVersion && view.Common < view.Next {
		lines = append(lines, fmt.Sprintf("Version %d can be finalized now: run 'finalize to %d'.", view.Common, view.Common))
	}
	count := fmt.Sprintf("%d of %d members can run version %d.", view.Ready, view.Total, view.Next)
	if view.Ready == view.Total {
		return append(lines, count+fmt.Sprintf(" Run 'finalize to %d'.", view.Next))
	}
	return append(lines, count+fmt.Sprintf(" Version %d stays off until every member can and you run 'finalize to %d'.", view.Next, view.Next))
}

// upgradeView converts the driver's report; the node counts the members that can run the next
// version and all members, the omitted ones included.
func upgradeView(report ring.UpgradeReport) UpgradeView {
	view := UpgradeView{ClusterVersion: int32(report.ClusterVersion), Next: int32(report.NextVersion), Common: int32(report.CommonVersion),
		Omitted: int32(report.Omitted), Ready: int32(report.Ready), Total: int32(report.Total)}
	for _, row := range report.Rows {
		view.Rows = append(view.Rows, UpgradeViewRow{ID: row.Node, Build: row.Build, Min: int32(row.Min), Max: int32(row.Max), Ready: row.Ready, Reason: row.Reason})
	}
	return view
}

// olderNodeRefusal rewords a node's "not an admin command" refusal of one of the two upgrade
// statements: the node runs a build older than this CLI, which a CLI is never meant to outrun.
func olderNodeRefusal(err error, statement string) error {
	if refusal, ok := ringRefusalOf(err); ok && strings.Contains(refusal.Message, "is not an admin command") {
		return ringRefusal("", "this node does not know the statement '%s': it runs a build older than this CLI. Upgrade the node to this CLI's release, then run it again.", statement)
	}
	return err
}

// statusUpgrade prints what every member of the cluster can run.
func (s *RingSession) statusUpgrade(ctx context.Context) (RingOutput, error) {
	report, err := s.api.UpgradeStatus(ctx)
	if err != nil {
		return RingOutput{}, olderNodeRefusal(err, "status upgrade")
	}
	return ringLines(FormatUpgradeStatus(upgradeView(report), cluster.ReleaseOf)...), nil
}

// finalize moves the cluster version. There is no prompt: the statement names its target, and the
// server refuses it, changing nothing, unless every member can run it.
func (s *RingSession) finalize(ctx context.Context, st Statement) (RingOutput, error) {
	target, _ := st.Arg("version")
	if target.Int < 1 || target.Int > 255 {
		return RingOutput{}, ringRefusal("INVALID_ARGUMENT", "a cluster version is 1 to 255 and 'finalize to %d' names %d. Nothing was sent. Run 'status upgrade' to see the version every member can run", target.Int, target.Int)
	}
	outcome, err := s.api.Finalize(ctx, int(target.Int))
	if err != nil {
		return RingOutput{}, olderNodeRefusal(err, fmt.Sprintf("finalize to %d", target.Int))
	}
	return ringLines("OK  "+outcome.Result, finalizeIsPermanent), nil
}
