package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
	"github.com/hoarddb/hoarddb-server/cluster"
)

// ringAloneSetupNote closes nodes and status on a node that holds no cluster state: no epoch, no leader. Every node
// forms a cluster of one on its first start, so this is a node that is still starting or has not yet won its election.
const ringAloneSetupNote = "This node has no cluster state yet: it is still starting, or has not elected itself. " +
	"Run 'status' again in a moment; if it stays like this, read the server log."

// ringAloneMemberNote closes nodes and status on a bootstrapped cluster of one: the only fix worth naming is the
// statement that adds a member.
const ringAloneMemberNote = "This node is the only member of its cluster. Add others with 'join <node>@<addr>' (for example 'join node2@node2:4433')."

// ringAloneNote picks the closing line for a node with at most one member. A node that has an epoch or a leader holds
// cluster state, so telling it to enable clustering names a fix for a problem it does not have.
func ringAloneNote(epoch int64, leader string) string {
	if epoch >= 1 || leader != "" {
		return ringAloneMemberNote
	}
	return ringAloneSetupNote
}

// clusterVersionText is status's cluster version fact: the number, and the release that first
// carried it when this CLI's release table records one, as ("Cluster version: <V>
// (<release>)"). A CLI is the node's release or newer, so its table knows every release the
// node can be at; a level no release records prints the number alone.
func clusterVersionText(version int32, releaseOf func(level uint8) string) string {
	if version < 1 || version > 255 {
		return fmt.Sprint(version)
	}
	if release := releaseOf(uint8(version)); release != "" {
		return fmt.Sprintf("%d (%s)", version, terminalSafe(release))
	}
	return fmt.Sprint(version)
}

// nodes lists the members the node holds, one row each, then the voter count and the view's numbers.
//
// The topology reply carries id, state and data address only, so ROLE cannot tell a data node from a witness
// and the Voters line cannot name which members vote. ROLE is "member" for every row and the Voters line is
// the count describe_node reports, until the wire carries a voter flag.
func (s *RingSession) nodes(ctx context.Context) (RingOutput, error) {
	view, err := s.api.ClusterView(ctx)
	if err != nil {
		return RingOutput{}, err
	}
	if len(view.Members) == 0 {
		return RingOutput{}, ringRefusal("", "this node has no cluster state yet, so there are no members to show. "+
			"It may still be starting: run 'nodes' again in a moment; 'status' shows this node's own view")
	}
	rows := make([][3]string, len(view.Members))
	widths := [3]int{len("NODE"), len("STATE"), len("ADDRESS")}
	for i, member := range view.Members {
		rows[i] = [3]string{terminalSafe(member.ID), terminalSafe(member.State), terminalSafe(nodeAddress(member))}
		for column, cell := range rows[i] {
			widths[column] = max(widths[column], len(cell))
		}
	}
	line := func(cells [3]string, role string) string {
		return fmt.Sprintf("%-*s  %-*s  %-*s  %s", widths[0], cells[0], widths[1], cells[1], widths[2], cells[2], role)
	}
	lines := []string{line([3]string{"NODE", "STATE", "ADDRESS"}, "ROLE")}
	for _, cells := range rows {
		lines = append(lines, line(cells, "member"))
	}
	// A node that cannot describe itself leaves the Voters line out rather than guess it.
	node, describeErr := s.api.DescribeNode(ctx)
	if describeErr == nil && node.Voters > 0 {
		lines = append(lines, fmt.Sprintf("Voters: %d of %d members", node.Voters, len(view.Members)))
	}
	lines = append(lines, fmt.Sprintf("epoch %d, state_seq %d", view.Epoch, view.StateSeq))
	if len(view.Members) == 1 {
		lines = append(lines, ringAloneNote(max(view.Epoch, node.Epoch), node.Leader))
	}
	return RingOutput{Lines: lines}, nil
}

// nodeAddress is the address 'nodes' prints for a member: the one a driver connects to when the member
// published one. Otherwise it prints the cluster address, which is also what 'join' takes, marked (cluster)
// so an operator does not read it as a driver address. It is for reading; nothing dials it, because the
// cluster address serves no driver.
func nodeAddress(member ring.Member) string {
	if member.Addr != "" {
		return member.Addr
	}
	if member.DataAddr == "" {
		return ""
	}
	return member.DataAddr + " (cluster)"
}

// clusterStatus is the 'status' statement: the node's own view of the cluster, from describe_node.
func (s *RingSession) clusterStatus(ctx context.Context) (RingOutput, error) {
	node, catchUp, hasCatchUp, err := s.describeNodeForStatus(ctx)
	if err != nil {
		return RingOutput{}, statusDescribeNodeRefusal(err)
	}
	name := terminalSafe(node.NodeID)
	if node.MemberState != "" {
		name += " (" + terminalSafe(node.MemberState) + ")"
	}
	leader := "none"
	if node.Leader != "" {
		leader = terminalSafe(node.Leader)
	}
	facts := []fact{{"Node", name}, {"Epoch", fmt.Sprint(node.Epoch)}, {"Leader", leader}, {"Serving", ringServing(node.Serving)}}
	// A server older than the member sends no catch_up, and nil is "the server did not say", never
	// "caught up": the line is left out rather than guessed.
	if hasCatchUp && catchUp != nil {
		facts = append(facts, fact{"Catch-up", cluster.CatchUpStatus(*catchUp)})
	}
	facts = append(facts, fact{"Voters", fmt.Sprintf("%d of %d members", node.Voters, node.Members)})
	if node.KeyID != "" {
		facts = append(facts, fact{"Key id", terminalSafe(node.KeyID)})
	}
	if node.ClusterIdentity != "" {
		facts = append(facts, fact{"Cluster identity", terminalSafe(node.ClusterIdentity)})
	}
	if node.StateRange != "" {
		facts = append(facts, fact{"State version", terminalSafe(node.StateRange)})
	}
	if node.ClusterVersion > 0 {
		facts = append(facts, fact{"Cluster version", clusterVersionText(node.ClusterVersion, cluster.ReleaseOf)})
	}
	if node.PasswordKey != "" {
		facts = append(facts, fact{"Password key", passwordKeyText(node.PasswordKey)})
	}
	lines := strings.Split(strings.TrimRight(formatFacts(facts), "\n"), "\n")
	if len(node.RefusedPeers) > 0 {
		lines = append(lines, "Refused peers (another build; hoarddb-server -v prints state_level on each):")
		for _, line := range node.RefusedPeers {
			lines = append(lines, "  "+terminalSafe(line))
		}
	}
	if node.Members <= 1 {
		lines = append(lines, ringAloneNote(node.Epoch, node.Leader))
	}
	return RingOutput{Lines: lines, Result: statusResultWithCatchUp(node, catchUp, hasCatchUp)}, nil
}

// waitingMembersRefusal reports whether an error refusal names describe_node's waiting members,
// not any error that happens to contain the word "waiting" (for example a node waiting for its
// state to catch up with the log).
func waitingMembersRefusal(err error) bool {
	text := err.Error()
	for _, phrase := range []string{"waiting_members", "waiting_for", "waiting_left_ms", "waiting members", "whose sum overflows"} {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	return false
}

// statusDescribeNodeRefusal words why status has no node facts: an older server has no
// describe_node, a generic decode refusal says the answer was unreadable, and only a refusal that
// names the waiting members says the node waits for a down member.
func statusDescribeNodeRefusal(err error) error {
	text := err.Error()
	message := "this server does not answer describe_node, so there is no status to show. Run 'nodes' to list the members"
	switch {
	case waitingMembersRefusal(err):
		message = "this CLI cannot read this server's describe_node answer while the node waits for a down member, so there is no status to show. " +
			"Run 'nodes' to list the members, or run the command with a build whose driver reads the waiting members"
	case strings.Contains(text, "canonical layout"):
		message = "this CLI cannot read this server's describe_node answer: the server may be a newer build than this CLI, so there is no status to show. " +
			"Run 'nodes' to list the members"
	}
	return &RingError{Message: message, Exit: ExitRefused, Err: err}
}

// describeNodeForStatus reads the node and its catch_up in one describe_node request. The in-repo
// reader carries the waiting members the pinned driver drops; when it is absent (it reports the
// zero node) or fails, the driver's four members are used, where the server's held count already
// includes the waiting pairs so the node is never called caught up while it waits.
func (s *RingSession) describeNodeForStatus(ctx context.Context) (ring.NodeDescription, *cluster.CatchUp, bool, error) {
	if waiting, ok := s.api.(RingWaitingAPI); ok {
		node, state, present, waitErr := waiting.DescribeNodeWithWaiting(ctx)
		if waitErr == nil && (present || node.NodeID != "") {
			if !present {
				return node, nil, false, nil
			}
			return node, &state, true, nil
		}
		driverNode, driverErr := s.api.DescribeNode(ctx)
		if driverErr != nil {
			if waitErr != nil && waitingMembersRefusal(waitErr) {
				return ring.NodeDescription{}, nil, false, waitErr
			}
			return ring.NodeDescription{}, nil, false, driverErr
		}
		if driverNode.CatchUp == nil {
			return driverNode, nil, false, nil
		}
		fallback := catchUpState(driverNode.CatchUp)
		return driverNode, &fallback, true, nil
	}
	node, err := s.api.DescribeNode(ctx)
	if err != nil {
		return ring.NodeDescription{}, nil, false, err
	}
	if node.CatchUp == nil {
		return node, nil, false, nil
	}
	state := catchUpState(node.CatchUp)
	return node, &state, true, nil
}

// statusResult is the --json form of status: the facts the text prints, in snake_case. A fact the text
// leaves out when the server sends none is left out here too; catch_up in particular is absent, never
// false, when the server did not say. version is not part of it.
func statusResult(node ring.NodeDescription) map[string]any {
	state, hasCatchUp := legacyCatchUp(node.CatchUp)
	return statusResultWithCatchUp(node, state, hasCatchUp)
}

// legacyCatchUp converts the pinned driver's catch_up for callers that do not use describeNodeForStatus.
func legacyCatchUp(state *ring.CatchUp) (*cluster.CatchUp, bool) {
	if state == nil {
		return nil, false
	}
	converted := catchUpState(state)
	return &converted, true
}

// statusResultWithCatchUp is status's --json result with the catch_up state status read.
func statusResultWithCatchUp(node ring.NodeDescription, state *cluster.CatchUp, hasCatchUp bool) map[string]any {
	refused := node.RefusedPeers
	if refused == nil {
		refused = []string{}
	}
	result := map[string]any{"node_id": node.NodeID, "member_state": node.MemberState, "epoch": node.Epoch,
		"serving": node.Serving, "members": node.Members, "voters": node.Voters, "uptime_seconds": node.UptimeMS / 1000, "refused_peers": refused}
	if node.Leader != "" {
		result["leader"] = node.Leader
	}
	if hasCatchUp && state != nil {
		catchUp := map[string]any{"pairs_behind": state.PairsBehind, "held": state.Held, "seeding": state.Seeding,
			"checked": state.Checked, "caught_up": state.CaughtUp()}
		if state.Waiting > 0 {
			catchUp["waiting"] = state.Waiting
			catchUp["waiting_for"] = state.WaitingFor
			catchUp["waiting_left_ms"] = state.WaitingLeftMS
			if len(state.WaitingMembers) > 1 {
				waits := make([]map[string]any, len(state.WaitingMembers))
				for i, wait := range state.WaitingMembers {
					waits[i] = map[string]any{"member": wait.Member, "pairs": wait.Pairs, "left_ms": wait.LeftMS}
				}
				catchUp["waiting_members"] = waits
			}
		}
		result["catch_up"] = catchUp
	}
	for key, value := range map[string]string{"key_id": node.KeyID, "cluster_identity": node.ClusterIdentity, "state_range": node.StateRange,
		"password_key": node.PasswordKey} {
		if value != "" {
			result[key] = value
		}
	}
	if node.ClusterVersion > 0 {
		result["cluster_version"] = node.ClusterVersion
	}
	return result
}

// catchUpText words describe_node's catch_up for the Catch-up line of 'status'. It is the server's
// own wording, so the line an operator reads here is the one the node logs and the admin answer
// carries: what is still behind or held or waiting for a down member, that stopping another node
// now can lose writes acknowledged with one copy, and the command that shows it done (BUG-1046).
func catchUpText(state *ring.CatchUp) string {
	return cluster.CatchUpStatus(catchUpState(state))
}

// catchUpState reads the pinned driver's catch_up into the server's shape. Its held count already
// includes the waiting pairs; the waiting members are read through RingWaitingAPI (describeNodeForStatus).
func catchUpState(state *ring.CatchUp) cluster.CatchUp {
	if state == nil {
		return cluster.CatchUp{}
	}
	return cluster.CatchUp{PairsBehind: state.PairsBehind, Held: state.Held, Seeding: state.Seeding, Checked: state.Checked}
}

// passwordKeyText words describe_node's password_key; "held" stays the bare word a script after
// 'join' waits for.
func passwordKeyText(status string) string {
	switch status {
	case "fetching":
		return "fetching (logins wait until this node receives the cluster's key)"
	case "none_yet":
		return "none yet (the cluster has no users)"
	case "witness":
		return "witness (serves no logins)"
	}
	return terminalSafe(status)
}

// ringServing words describe_node's serving value; a not-serving node is told which command shows why.
func ringServing(serving string) string {
	switch serving {
	case "ok":
		return "ok"
	case "no_quorum":
		return "no quorum: no leader is known. A majority of the voters must be up and reach each other; run 'nodes' to see which members are down"
	case "lease_lapsed":
		return "lease lapsed: reads and writes are refused until it renews. Run 'nodes' to see which members are down"
	case "epoch_behind":
		return "behind the cluster: this node learned of a later epoch and refuses requests until it has applied it. It catches up by itself in seconds; if it does not, run 'nodes' to see whether it still reaches the leader"
	case "replaying":
		return "replaying its log: this node is applying its saved cluster state and serves nothing yet. It finishes by itself; if it does not, read the server log"
	case "diverged":
		return "diverged: this node refused a committed entry its leader cannot have appended and is stopping. Start it on the build the leader runs; keep its data directory"
	}
	return terminalSafe(serving)
}
