package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// remove-node on the leader: a member that is down or dead is taken out of the vote and its row is
// committed removed, which stays as the record that the identity was revoked. The copying of its
// pairs is not done here: it is what a member committed dead already causes, on the survivors.
//
// Cost: no state per bucket or store, no goroutine, no metric beyond the aggregate statement
// counter's remove_node outcomes. Per statement: the gate reads the committed seed bitmaps once
// (O(slots x databases x members)), one commit, one Raft configuration change for a member that is
// still configured. The state grows by one row without a bitmap per removal.

// RemoveAfterVoteHook is a test seam: the leader calls it with the member's id after the first
// check of its row and before the vote is taken, so a test can bring the member back in the window
// the vote step leaves open. It cannot run after the vote: a member out of the Raft configuration
// hears no leader and cannot return, so the return is made while it is still configured and the
// vote that follows is the one the undo gives back. Nil in production.
var RemoveAfterVoteHook func(id string)

// RemoveVoteTakenHook is a test seam: the leader calls it with the member's id right after the
// member left the Raft configuration and before the last check of its row, so a test can kill the
// leader or change the cluster in the window the vote step opens. Nil in production.
var RemoveVoteTakenHook func(id string)

// runSeam calls a test seam with the membership slot handed back, so the test can run statements
// and activation asks of its own, and takes the slot again before the statement goes on. A nil
// seam does nothing.
func (n *Node) runSeam(ctx context.Context, hook func(string), id string) error {
	if hook == nil {
		return nil
	}
	n.cl.membershipDone()
	hook(id)
	if err := n.cl.membershipTurn(ctx); err != nil {
		n.cl.membershipSlot <- struct{}{} // the caller's deferred release needs the slot held
		return err
	}
	return nil
}

// removeSettleWait bounds the wait for the leader to apply the log it holds before it reads the
// state the statement decides on: a new leader may not have applied its predecessor's tail yet.
const removeSettleWait = 5 * time.Second

// removeNodeVersion is the first cluster version that carries a removal: its body holds a signed
// ledger entry, which a member of the release before this one reads as an unknown field and so
// refuses, and its rules (the voter guard, the finalize that skips removed rows) are this release's.
const removeNodeVersion = 8

// removeNeedsVersion is the refusal of a removal in a cluster that has not been finalized to the
// version that carries it.
func removeNeedsVersion(id string, have uint8) error {
	return filled(cluster.CodeInvalidArgument,
		"cannot remove <node>: the cluster runs version <have>, and remove-node needs version <need>, which every member must run a build that supports. Nothing was changed. "+
			"Run status upgrade on a member to see which members are ready, upgrade the ones that are not, then finalize to <need>, and run remove-node <node> again. Finalize before the next release too: a cluster left at version <have> is refused by it",
		"<node>", id, "<have>", strconv.Itoa(int(have)), "<need>", strconv.Itoa(removeNodeVersion))
}

// removedAlready is the gate's answer for a member whose row is removed: the statement has
// nothing to commit and answers from the row.
type removedAlready struct {
	id    string
	epoch int64
}

// Error describes the answer, which the statement turns into its success line.
func (r *removedAlready) Error() string {
	return fmt.Sprintf("%s is already removed (epoch %d)", r.id, r.epoch)
}

// removeGate is the state-only half of remove-node. It looks at the committed state alone and
// answers the first refusal the statement owes, checking in this order: the member's own state
// (only a down or dead member may be removed), whether another change is running, whether copies
// are still being made, the voter margin, and the pairs only this member held. When none refuses,
// it returns the pairs no active member holds, so the caller can ask for --accept-loss. A member
// already removed answers *removedAlready.
func removeGate(state cluster.ClusterState, id string, acceptLoss bool) (soleCopies, error) {
	row, known := reconcileMember(state, id)
	if !known {
		return soleCopies{}, filled(cluster.CodeNotFound,
			"node <node> is not a member of this cluster, so there is nothing to remove. Nothing was changed. Run 'nodes' to see the members",
			"<node>", id)
	}
	switch row.State {
	case cluster.MemberDown, cluster.MemberDead:
	case cluster.MemberRemoved:
		return soleCopies{}, &removedAlready{id: id, epoch: state.Epoch}
	default:
		return soleCopies{}, removeNotDown(id, row)
	}
	if err := removeOneChangeAtATime(state, id); err != nil {
		return soleCopies{}, &voteMustReturn{cause: err}
	}
	if err := removeVoterMargin(state, row); err != nil {
		return soleCopies{}, &voteMustReturn{cause: err}
	}
	sole := soleCopiesOf(state, id)
	if sole.pairs > 0 && !acceptLoss {
		return soleCopies{}, removeWouldLoseCopies(id, sole)
	}
	return sole, nil
}

// voteMustReturn marks a refusal that changes what the cluster needs from the vote: when the
// leader meets it after it took the member out of the vote, the vote goes back, because the
// cluster must not stay with fewer voters than the check that allowed the statement counted on. It
// wraps the refusal, which is what the caller sees through errors.As.
type voteMustReturn struct{ cause error }

func (v *voteMustReturn) Error() string { return v.cause.Error() }
func (v *voteMustReturn) Unwrap() error { return v.cause }

// removeOneChangeAtATime: another member joining or leaving, or a copy of a database being made
// from a source that stays, means data is moving and one membership change runs at a time.
func removeOneChangeAtATime(state cluster.ClusterState, id string) error {
	for _, other := range state.Members {
		if other.ID == id || (other.State != cluster.MemberJoining && other.State != cluster.MemberLeaving) {
			continue
		}
		return filled(cluster.CodeInvalidArgument,
			"cannot remove <node>: <other> is <state>, and one membership change runs at a time while data moves. Nothing was changed. "+
				"Run 'status seeding' on <other> to follow it, and run 'remove-node <node>' again when <other> is active",
			"<node>", id, "<other>", other.ID, "<state>", other.State.String())
	}
	var sources []string
	for _, member := range state.Members {
		if member.ID != id && !member.Witness && member.State == cluster.MemberActive {
			sources = append(sources, member.ID)
		}
	}
	table := cluster.BuildTable(state)
	rows := newSeedBitRows(state)
	for _, database := range state.Databases {
		if !copyBeingMade(state, table, rows, database, id, sources) {
			continue
		}
		ready, total := cluster.CopiesReadyOn(state, database, table)
		return filled(cluster.CodeInvalidArgument,
			`cannot remove <node>: database "<db>" is still copying (<ready> of <total> copies ready), and one membership change runs at a time while data moves. Nothing was changed. `+
				"Run 'describe database <db>' to follow it, and run 'remove-node <node>' again when every copy is ready",
			"<node>", id, "<db>", database.Name, "<ready>", strconv.Itoa(ready), "<total>", strconv.Itoa(total))
	}
	return nil
}

// copyBeingMade reports whether some pair of database has an active copy, other than the member
// being removed, that lacks its SEEDED bit while an active member that stays holds the pair: a
// copy that a source can serve is being made. A pair only the removed member or a down member
// holds has no such source, so it is the loss gate's and not "copying".
func copyBeingMade(state cluster.ClusterState, table *cluster.SlotTable, rows seedBitRows, database cluster.Database, id string, sources []string) bool {
	making := false
	for slot := range uint16(8192) {
		table.ForEachCopy(slot, int(database.RF), func(copyOn string) {
			if making || copyOn == id || rows.Holds(copyOn, database.ID, slot) {
				return
			}
			if row, ok := reconcileMember(state, copyOn); !ok || row.State != cluster.MemberActive {
				return
			}
			making = slices.ContainsFunc(sources, func(source string) bool { return rows.Holds(source, database.ID, slot) })
		})
		if making {
			return true
		}
	}
	return false
}

// removeVoterMargin: with fewer than 3 voters left, a database at 2 or more copies cannot elect or
// commit with the margin its factor needs. The member is subtracted only when the state still lists
// it as a voter, so the count is right on the state before and after its vote is taken.
func removeVoterMargin(state cluster.ClusterState, row cluster.Member) error {
	left := len(state.Voters)
	if slices.Contains(state.Voters, row.ID) {
		left--
	}
	if left >= 3 {
		return nil
	}
	for _, database := range state.Databases {
		if database.RF < 2 {
			continue
		}
		return filled(cluster.CodeInvalidArgument,
			`cannot remove <node>: it would leave <left> voters, and database "<db>" keeps <rf> copies (replication factor <rf>), which needs at least 3 voters. Nothing was changed. `+
				"Bring <node> back with 'replace-node <node> --with <node>@<addr> --key-id <key id>'",
			"<node>", row.ID, "<left>", strconv.Itoa(left), "<db>", database.Name, "<rf>", strconv.Itoa(int(database.RF)), "<addr>", row.DataAddr)
	}
	return nil
}

// removeNotDown is the refusal of a member that is not down or dead.
func removeNotDown(id string, row cluster.Member) error {
	text := "cannot remove <node>: it is <state>, and remove-node takes out a member that is down or dead. Nothing was changed. " +
		"Stop <node>, wait until 'nodes' shows it down, then run 'remove-node <node>'"
	if row.State == cluster.MemberJoining {
		text += ". Run 'status seeding' on <node> to follow its join, or 'replace-node <node> --with <node>@<addr> --key-id <key id>' to start it over"
	}
	return filled(cluster.CodeConflict, text, "<node>", id, "<state>", row.State.String(), "<addr>", row.DataAddr)
}

// removeWouldLoseCopies: the member alone holds, or alone may hold, the pairs counted.
func removeWouldLoseCopies(id string, sole soleCopies) error {
	where := fmt.Sprintf(`database "%s" (replication factor %d)`, sole.database, sole.rf)
	if sole.databases > 1 {
		where += fmt.Sprintf(" and %d other databases", sole.databases-1)
	}
	return filled(cluster.CodeInvalidArgument,
		"remove-node <node> would leave <n> pairs of <where> with no copy: no other active member has reported one, so their documents would be lost. Nothing was changed. "+
			"If <node> is only down, start <node> again; or wait a few seconds for the members' reports and retry; "+
			"or, to accept the loss, run 'remove-node <node> --accept-loss'",
		"<node>", id, "<n>", strconv.Itoa(sole.pairs), "<where>", where)
}

// removeLine is the one line a committed removal prints: who was removed, in which state, at which
// epoch, what the other members do next, and the pairs accepted as lost.
func removeLine(id string, was cluster.MemberState, state cluster.ClusterState, sole soleCopies) string {
	line := fmt.Sprintf("Removed %s (it was %s; epoch %d). The other members copy the pairs it held to new holders where a database keeps 2 or more copies and members remain to hold them: run 'status seeding' on a member to follow it.",
		id, was, state.Epoch)
	if sole.pairs > 0 {
		line += fmt.Sprintf(" It accepted the loss of %d pairs in %s, which no active member held.", sole.pairs, sole.inDatabases())
	}
	return line
}

// removedLine is the answer to a statement for a member that is already removed: nothing was
// committed.
func removedLine(id string, epoch int64) string {
	return fmt.Sprintf("%s is already removed (epoch %d). Nothing was changed. It returns only as a new node: start it on an empty ring directory, then run 'join %s@<addr> --key-id <key id>' on any member",
		id, epoch, id)
}

// removeUnfinished is the answer when the vote was taken and the row could not be committed for a
// reason that leaves the member as it was before: it is no worse off, the repeat finishes it.
func removeUnfinished(id string, cause error) error {
	return filled(cluster.CodeUnavailable,
		"remove-node <node> took <node> out of the vote and could not finish: <cause>. Run 'remove-node <node>' again",
		"<node>", id, "<cause>", strings.TrimRight(cause.Error(), ". "))
}

// removeOnLeader is remove-node run on the leader, inside the membership turn.
//
// The vote is taken out of the Raft configuration before the row is committed, so a leader that
// dies in between leaves a state a repeat of the statement can finish. The steps are: wait until
// this leader has applied its log; check the gates on that state; take the member out of the Raft
// configuration; check the gates again on a fresh state and commit the removed row at that state's
// position; and put the vote back if a second check refuses or the commit fails because the
// member returned.
func (n *Node) removeOnLeader(ctx context.Context, id string, acceptLoss bool) (MembershipOutcome, error) {
	if !n.raft.SettledWithin(removeSettleWait) {
		return MembershipOutcome{}, filled(cluster.CodeUnavailable,
			"the leader has not applied its log yet, so remove-node <node> cannot read the members it decides on. Nothing was changed. Run 'remove-node <node>' again in a few seconds",
			"<node>", id)
	}
	state := n.raft.State()
	if state.ClusterVersion < removeNodeVersion {
		return MembershipOutcome{}, removeNeedsVersion(id, state.ClusterVersion)
	}
	if _, err := removeGate(state, id, acceptLoss); err != nil {
		return removeAnswer(id, state, err)
	}
	row, _ := reconcileMember(state, id)
	if err := n.runSeam(ctx, RemoveAfterVoteHook, id); err != nil {
		return MembershipOutcome{}, err
	}
	tookVote, err := n.takeVote(id, state)
	if err != nil {
		return MembershipOutcome{}, fmt.Errorf("taking %s out of the vote: %w", id, err)
	}
	if err := n.runSeam(ctx, RemoveVoteTakenHook, id); err != nil {
		return MembershipOutcome{}, err
	}
	var sole soleCopies
	var committed cluster.ClusterState
	commitErr := retryStateMoved(func() error {
		committed = n.raft.State()
		var gateErr error
		if sole, gateErr = removeGate(committed, id, acceptLoss); gateErr != nil {
			return gateErr
		}
		_, proposeErr := n.proposeAtSeq(ctx, cluster.CommandSetMemberState, removedBody(committed, id, n.raft.SignEntry(committed, cluster.LedgerEntry{Kind: cluster.LedgerRemove, ID: id})), uint64(committed.StateSeq))
		return proposeErr
	})
	if commitErr != nil {
		return n.removeFailed(id, tookVote && slices.Contains(state.Voters, id), tookVote, commitErr)
	}
	n.warnRemoveLoss(id, sole)
	now := n.topology.Refresh()
	return MembershipOutcome{Epoch: now.Epoch, StateSeq: now.StateSeq, Result: removeLine(id, row.State, now, sole)}, nil
}

// removeAnswer turns the gate's answer into the statement's: a removed row is a success that
// committed nothing, anything else is the refusal.
func removeAnswer(id string, state cluster.ClusterState, err error) (MembershipOutcome, error) {
	var already *removedAlready
	if errors.As(err, &already) {
		return MembershipOutcome{Epoch: state.Epoch, StateSeq: state.StateSeq, Result: removedLine(id, already.epoch)}, nil
	}
	var held *voteMustReturn
	if errors.As(err, &held) {
		err = held.cause
	}
	return MembershipOutcome{}, err
}

// takeVote takes id out of the Raft configuration, which commits SET_VOTERS{false} for a voter. It
// reports whether it changed anything, so a refusal after it knows whether there is a vote to put
// back. A member the library does not hold and the state does not list is left alone.
func (n *Node) takeVote(id string, state cluster.ClusterState) (bool, error) {
	configured, err := n.raft.Configured(id)
	if err != nil {
		return false, err
	}
	if !configured && !slices.Contains(state.Voters, id) {
		return false, nil
	}
	if _, err := n.raft.RemoveServer(id); err != nil {
		return false, err
	}
	return true, nil
}

// removedBody is SET_MEMBER_STATE{removed} from the state and incarnation the leader read, with
// the member's seed bits cleared so the tombstone carries no bitmap.
func removedBody(state cluster.ClusterState, id string, sigs []cluster.LedgerSignature) []byte {
	row, _ := reconcileMember(state, id)
	elems := bsoncore.AppendStringElement(nil, "id", id)
	elems = bsoncore.AppendStringElement(elems, "state", cluster.MemberRemoved.String())
	elems = bsoncore.AppendStringElement(elems, "expect_state", row.State.String())
	elems = bsoncore.AppendInt64Element(elems, "incarnation", row.Incarnation)
	elems = bsoncore.AppendBooleanElement(elems, "clear_bits", true)
	elems = append(elems, cluster.LedgerSigsElement(sigs)...)
	return bsoncore.BuildDocument(nil, elems)
}

// removeFailed answers a failure after the vote step. The vote goes back when the member is no
// longer down or dead (it returned between the vote and the row, and would be an active member the
// leader no longer replicates to) and when the refusal is one that depends on the voters or on
// another change (the voter margin, a join or a copy that started): the cluster is then as it was
// and the answer says so. A member that is still down or dead and refused only for a loss it now
// shows is no worse off, and the answer says what was done and that the repeat finishes it.
func (n *Node) removeFailed(id string, wasVoter, tookVote bool, err error) (MembershipOutcome, error) {
	var already *removedAlready
	if errors.As(err, &already) {
		return MembershipOutcome{Epoch: already.epoch, StateSeq: n.raft.State().StateSeq, Result: removedLine(id, already.epoch)}, nil
	}
	var held *voteMustReturn
	cause := err
	if errors.As(err, &held) {
		cause = held.cause
	}
	if !tookVote {
		return MembershipOutcome{}, cause
	}
	now, known := reconcileMember(n.raft.State(), id)
	returned := known && now.State != cluster.MemberDown && now.State != cluster.MemberDead
	if returned || held != nil {
		if backErr := n.putVoteBack(id, now.DataAddr, wasVoter); backErr != nil {
			return MembershipOutcome{}, filled(cluster.CodeUnavailable,
				"remove-node <node> took <node> out of the vote, found the cluster changed, and could not put it back: <cause>. Run 'replace-node <node> --with <node>@<addr> --key-id <key id>' to bring it back into the vote",
				"<node>", id, "<cause>", strings.TrimRight(backErr.Error(), ". "), "<addr>", now.DataAddr)
		}
		return MembershipOutcome{}, putBack(cause)
	}
	return MembershipOutcome{}, removeUnfinished(id, cause)
}

// putVoteBack re-enters id in the Raft configuration and, when it held a vote before the statement,
// gives the vote back at once: a member that is down cannot be promoted by its own return, and a
// returned one should not wait for the promotion retry.
func (n *Node) putVoteBack(id, addr string, wasVoter bool) error {
	if err := n.raft.ReenterAsJoiner(id, addr); err != nil {
		return err
	}
	if !wasVoter {
		return nil
	}
	if _, err := n.raft.Promote(id); err != nil {
		return fmt.Errorf("promoting %s again: %w", id, err)
	}
	return nil
}

// putBack rewords a refusal that said nothing was changed for the case where the vote was taken
// and given back: the cluster is as it was, and the text says what happened instead.
func putBack(err error) error {
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		return err
	}
	text := strings.Replace(refusal.Message, "Nothing was changed.", "The member's vote was taken and has been put back, so the cluster is as it was.", 1)
	return &cluster.Error{Code: refusal.Code, Message: text}
}

// warnRemoveLoss writes an accepted loss to the leader's log as the row is committed.
func (n *Node) warnRemoveLoss(id string, sole soleCopies) {
	if sole.pairs > 0 {
		n.cl.warn(fmt.Sprintf("remove-node %s accepted the loss of %d pairs in %s, which no active member held", id, sole.pairs, sole.inDatabases()))
	}
}

// leaseMemberCount is the member count of the lease configuration: the rows that are not removed.
// A removed row is a record, not a member; one member leases itself, and counting a tombstone
// would put a lone survivor on the multi-member lease path.
func leaseMemberCount(state cluster.ClusterState) int {
	count := 0
	for _, member := range state.Members {
		if member.State != cluster.MemberRemoved {
			count++
		}
	}
	return count
}

// RaftConfigured reports whether id is in this node's Raft configuration, for the harness.
func (n *Node) RaftConfigured(id string) (bool, error) { return n.raft.Configured(id) }

// InboundConnectionsFrom counts the connections the member peer holds open to this node's data,
// control, seed and identity servers, for the harness.
func (n *Node) InboundConnectionsFrom(peer string) int { return n.cl.net.InboundFrom(peer) }

// ControlClientHeld reports whether this node holds a control client for peer, for the harness.
func (n *Node) ControlClientHeld(peer string) bool { return n.cl.ctrl.Held(peer) }

// PooledConnectionsTo counts the connection sets this node's network holds to peer, for the harness.
func (n *Node) PooledConnectionsTo(peer string) int { return n.cl.net.PooledTo(peer) }

// RaftInboundFrom counts the Raft connections the member peer holds open to this node, for the harness.
func (n *Node) RaftInboundFrom(peer string) int { return n.raft.InboundFrom(peer) }
