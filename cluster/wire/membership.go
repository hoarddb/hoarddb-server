package wire

import (
	"context"
	entropy "crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// This file is the node-side behaviour of the membership commands (membership node-side plan
// sections 2, 3 and 6): join and promote run on the Raft leader; a command entered on any other
// member is forwarded to the leader once; cluster.allow_membership is read first on the node the
// statement enters and again on the leader. replace_node is replace.go (BUG-0870); leave and
// remove_node are the next slice and refuse here by name.
//
// Cost: no goroutine of its own and no state per bucket or store. Per forwarded command one
// control-channel round trip and one ledger entry of about 100 bytes (membershipLedgerCap per
// node); per join one identity connection and two to four Raft operations.

const (
	// membershipLedgerCap bounds the leader's memory of answered forwarded commands.
	membershipLedgerCap = 256
	// membershipBudget bounds one membership statement from entry to answer.
	membershipBudget = 60 * time.Second
	// activationAskEvery is how often a joiner repeats its ask to be activated.
	activationAskEvery = 500 * time.Millisecond
	// activationRetries bounds how often the leader stamps an activation again after STATE_MOVED.
	activationRetries = 5
)

// membershipOps is the MembershipOps of a networked node.
type membershipOps struct{ n *Node }

// NewMembership returns the MembershipOps of node, for WithMembership. A node with no cluster
// has none to change and keeps NoMembership.
func NewMembership(node *Node) MembershipOps { return membershipOps{n: node} }

// Join registers node id at addr (plan section 3.1), which must answer with the key keyID names.
func (m membershipOps) Join(ctx context.Context, id, addr, keyID string, witness bool) (MembershipOutcome, error) {
	return m.n.runMembership(ctx, transport.MembershipRelay{Cmd: transport.MembershipJoin, NodeID: id, DataAddr: addr, Witness: witness, KeyID: keyID})
}

// Promote makes member id a voter while a slot is free (plan section 3.1, step 10).
func (m membershipOps) Promote(ctx context.Context, id string) (MembershipOutcome, error) {
	return m.n.runMembership(ctx, transport.MembershipRelay{Cmd: transport.MembershipPromote, NodeID: id})
}

// Leave is refused in this build: it names the statement that takes out a member that is down or dead.
func (m membershipOps) Leave(_ context.Context, id string) (MembershipOutcome, error) {
	if err := m.n.membershipAllowed(); err != nil {
		return MembershipOutcome{}, err
	}
	return MembershipOutcome{}, leaveRefusal(id)
}

// RemoveNode takes a down or dead member out of the cluster (remove_node.go).
func (m membershipOps) RemoveNode(ctx context.Context, id string, acceptLoss bool) (MembershipOutcome, error) {
	return m.n.runMembership(ctx, transport.MembershipRelay{Cmd: transport.MembershipRemoveNode, NodeID: id, AcceptLoss: acceptLoss})
}

// ReplaceNode gives the identity of a down or dead member to the process at its own address that
// lost its data (BUG-0870, replace.go).
func (m membershipOps) ReplaceNode(ctx context.Context, id, addr, keyID string, acceptLoss bool) (MembershipOutcome, error) {
	return m.n.runMembership(ctx, transport.MembershipRelay{Cmd: transport.MembershipReplaceNode, NodeID: id, DataAddr: addr, AcceptLoss: acceptLoss, KeyID: keyID})
}

func notBuiltYet(statement string) error {
	return membershipRefusal(cluster.CodeInvalidArgument,
		"%s is not available yet: this build does not run it. Run 'nodes' to see the members; join, promote, replace-node and remove-node are available now", statement)
}

// leaveRefusal is the answer to leave: a running member stays a member, and a node that is down or
// dead is taken out by remove-node.
func leaveRefusal(id string) error {
	return filled(cluster.CodeInvalidArgument,
		"leave is not available yet: this build does not run it. To take out a member that is down or dead, run 'remove-node <node>'. "+
			"Run 'nodes' to see the members; join, promote, replace-node and remove-node are available now",
		"<node>", id)
}

// membershipName is the statement a command byte comes from, for texts and counters.
func membershipName(cmd byte) string {
	switch cmd {
	case transport.MembershipJoin:
		return "join"
	case transport.MembershipPromote:
		return "promote"
	case transport.MembershipLeave:
		return "leave"
	case transport.MembershipRemoveNode:
		return "remove_node"
	case transport.MembershipReplaceNode:
		return "replace_node"
	}
	return "activate"
}

// membershipAllowed is M1: cluster.allow_membership is false on this node.
func (n *Node) membershipAllowed() error {
	if n.cl != nil && n.cl.opts.MembershipLocked {
		return membershipRefusal(cluster.CodeInvalidArgument,
			"membership changes are locked on this node: cluster.allow_membership is false. Nothing was changed. "+
				"Set 'cluster.allow_membership: true' (HOARDDB_CLUSTER_ALLOW_MEMBERSHIP=1) on %s and restart it, or run the statement on a member where it is true", n.cfg.NodeID)
	}
	return nil
}

// runMembership is the entry of a statement on this node: the lock first, then the leader's work
// here or the forward to the leader.
func (n *Node) runMembership(ctx context.Context, ask transport.MembershipRelay) (outcome MembershipOutcome, err error) {
	defer func() { n.cl.countMembership(ask.Cmd, err) }()
	if n.cl == nil {
		return MembershipOutcome{}, ErrMembershipDisabled
	}
	if err := n.membershipAllowed(); err != nil {
		return MembershipOutcome{}, err
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, membershipBudget)
		defer cancel()
	}
	if n.raft.IsLeader() {
		return n.membershipOnLeader(ctx, ask)
	}
	return n.forwardMembership(ctx, ask)
}

// membershipOnLeader runs a command on this node, which leads. It never forwards. The ask's
// request id is not read here.
func (n *Node) membershipOnLeader(ctx context.Context, ask transport.MembershipRelay) (MembershipOutcome, error) {
	cmd, id, addr := ask.Cmd, ask.NodeID, ask.DataAddr
	if cmd != transport.MembershipActivate {
		if err := n.membershipAllowed(); err != nil {
			return MembershipOutcome{}, err
		}
	}
	if err := n.cl.membershipTurn(ctx); err != nil {
		return MembershipOutcome{}, err
	}
	defer n.cl.membershipDone()
	switch cmd {
	case transport.MembershipJoin:
		return n.joinOnLeader(ctx, id, addr, ask.KeyID, ask.Witness)
	case transport.MembershipPromote:
		return n.promoteOnLeader(ctx, id)
	case transport.MembershipReplaceNode:
		return n.replaceOnLeader(ctx, id, addr, ask.KeyID, ask.AcceptLoss)
	case transport.MembershipRemoveNode:
		return n.removeOnLeader(ctx, id, ask.AcceptLoss)
	case transport.MembershipActivate:
		return n.activateOnLeader(ctx, id)
	}
	if cmd == transport.MembershipLeave {
		return MembershipOutcome{}, leaveRefusal(id)
	}
	return MembershipOutcome{}, notBuiltYet(membershipName(cmd))
}

// membershipTurn takes the leader's one membership slot: join and promote change the Raft
// configuration one at a time, and two statements at once would only fight over state_seq.
func (c *clusterParts) membershipTurn(ctx context.Context) error {
	select {
	case c.membershipSlot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: "another membership change is still running on the leader, so this one waited and gave up. Nothing was changed. Run 'nodes' to see the members, then retry"}
	}
}

func (c *clusterParts) membershipDone() { <-c.membershipSlot }

// joinOnLeader is plan section 3.1 steps 2 to 12. A known id is answered from its committed row
// (a completed join stays answerable) and an unfinished one is finished from the row.
//
// keyID is the statement's --key-id: the key id the newcomer printed on its start-up line. The join
// dials the newcomer under no key, so this is the operator's one check that the node answering at
// the address is the one meant; a join without it is refused.
func (n *Node) joinOnLeader(ctx context.Context, id, addr, keyID string, witness bool) (MembershipOutcome, error) {
	if keyID == "" {
		return MembershipOutcome{}, joinNeedsKeyID(id, addr)
	}
	return n.runJoin(ctx, id, addr, keyID, witness, false)
}

// joinNeedsKeyID is the refusal of a join statement without --key-id.
func joinNeedsKeyID(id, addr string) error {
	return filled(cluster.CodeInvalidArgument,
		"join <node>@<addr> needs --key-id: the key id <node> printed on its start-up line (the 'key id' after its node id). Nothing was changed. "+
			"Run 'join <node>@<addr> --key-id <key id>' with that key id",
		"<node>", id, "<addr>", addr)
}

// joinerKeyRefusal is the refusal of a joiner that answered with another key than the statement's
// --key-id, or nil when they are the same.
func joinerKeyRefusal(id, addr, keyID, answered string) error {
	if keyID == answered {
		return nil
	}
	return keyIDRefusal("join", id, addr, keyID, answered)
}

// keyIDRefusal is the refusal of a join or a replace-node whose node answered with another key than
// the statement's --key-id. The dial is held to that key (peer.Network.AskExpecting), so the node
// was sent nothing.
func keyIDRefusal(statement, id, addr, keyID, answered string) error {
	verb, retry := "join <node>@<addr>", "join <node>@<addr> --key-id <answered>"
	if statement == "replace-node" {
		verb, retry = "replace <node> with <node>@<addr>", "replace-node <node> --with <node>@<addr> --key-id <answered>"
	}
	return filled(cluster.CodeInvalidArgument,
		"cannot "+verb+": the node that answered there holds key <answered>, and the statement names --key-id <keyid>. Nothing was changed, and that node was sent nothing. "+
			"If <answered> is the key id <node> printed on its start-up line, run '"+retry+"'; if it is not, another node answers at <addr>",
		"<node>", id, "<addr>", addr, "<answered>", answered, "<keyid>", keyID)
}

// JoinRegisterOnly registers the node at id and addr through the gates of join (the identity dial
// and its checks, J2, J3, the address rule) and stops there: the member is left joining and not a
// voter, for a caller that promotes and activates it itself. The RF 1 refusal is the one gate it
// does not apply, because the seeding tests join a node into clusters that hold data at any copy
// count. It is the leader's call and never forwards. It exists for the
// harness; the join statement is membershipOps.Join.
func (n *Node) JoinRegisterOnly(ctx context.Context, id, addr string) error {
	if n.cl == nil {
		return ErrMembershipDisabled
	}
	if err := n.cl.membershipTurn(ctx); err != nil {
		return err
	}
	defer n.cl.membershipDone()
	_, err := n.runJoin(ctx, id, addr, "", false, true)
	return err
}

// ProposeClusterVersion commits SET_CLUSTER_VERSION from to on this node's Raft, which must lead. It
// exists for the harness: the finalize statement is RU-4, and a test of a version that moves
// between a join's identity ask and its registration needs the move.
func (n *Node) ProposeClusterVersion(from, to uint8) error {
	state := n.raft.State()
	_, err := n.raft.Propose(cluster.Command{Version: cluster.CommandVersion, Kind: cluster.CommandSetClusterVersion,
		BaseSeq: uint64(state.StateSeq), Body: cluster.SetClusterVersionBody(from, to, state.Members)})
	return err
}

// runJoin is joinOnLeader; registerOnly stops it after the registration. An empty keyID checks no
// key (JoinRegisterOnly, the harness's own call).
func (n *Node) runJoin(ctx context.Context, id, addr, keyID string, witness, registerOnly bool) (MembershipOutcome, error) {
	state := n.raft.State()
	// A removed row is a record, not a member: its id registers again as a new node, under a newer
	// incarnation, through the same gates as a name the cluster has never seen.
	removedRow, wasRemoved := reconcileMember(state, id)
	wasRemoved = wasRemoved && removedRow.State == cluster.MemberRemoved
	if row, known := reconcileMember(state, id); known && !wasRemoved {
		if row.DataAddr != addr {
			return MembershipOutcome{}, idTaken(id, row.DataAddr, addr)
		}
		if keyID != "" {
			if err := joinerKeyRefusal(id, addr, keyID, cluster.KeyID(row.PublicKey)); err != nil {
				return MembershipOutcome{}, err
			}
		}
		if witness && !row.Witness {
			return MembershipOutcome{}, witnessRowDisagrees(id, addr)
		}
		if row.State != cluster.MemberJoining {
			return joinOutcome(state, row, addr, n.cfg.Voters), nil
		}
		if !registerOnly && !witness && !row.Witness {
			if err := joinRefusedAtRF1(id, addr, state.Databases); err != nil {
				return MembershipOutcome{}, err
			}
		}
		// A join retried after a lost reply, or one a leader change cut short: a node that holds
		// a joining row is not serving yet, so it is asked who it is and judged by its range
		// before anything more is committed for it, then the join is finished from the row.
		if err := n.checkJoinerRange(ctx, id, addr); err != nil {
			return MembershipOutcome{}, err
		}
		return n.finishJoin(ctx, id, addr, registerOnly)
	}
	// A witness moves no slots. The flag is checked against what the node says it is (J2) before
	// anything is committed, so a data node cannot pass this check by asking as a witness.
	if !registerOnly && !witness {
		if err := joinRefusedAtRF1(id, addr, state.Databases); err != nil {
			return MembershipOutcome{}, err
		}
	}
	if !registerOnly && !witness {
		if err := joinRefusedWhileAnotherSeeds(id, addr, state); err != nil {
			return MembershipOutcome{}, err
		}
	}
	if err := checkJoinAddress(id, addr, state); err != nil {
		return MembershipOutcome{}, err
	}
	ask := identityAsk{admit: true, unverified: true, joining: true, keyID: keyID, statement: "join"}
	if err := n.vouchForCutJoin(id, &ask); err != nil {
		return MembershipOutcome{}, err
	}
	identity, err := n.askIdentity(ctx, id, addr, ask)
	if err != nil {
		return MembershipOutcome{}, err
	}
	if witness && !identity.Witness {
		return MembershipOutcome{}, witnessFlagDisagrees(id, addr, witness)
	}
	if wasRemoved && identity.Incarnation <= removedRow.Incarnation {
		return MembershipOutcome{}, joinStaleIncarnation(id, addr, identity.Incarnation, removedRow.Incarnation)
	}
	if keyID != "" {
		if err := joinerKeyRefusal(id, addr, keyID, cluster.KeyID(identity.PublicKey)); err != nil {
			return MembershipOutcome{}, err
		}
	}
	member := cluster.Member{ID: id, Incarnation: identity.Incarnation, DataAddr: addr, ClientAddr: identity.ClientAddr, Witness: identity.Witness, PublicKey: identity.PublicKey}
	// The leader's first connections to the node, before its row commits, are held to the key
	// it just answered with.
	n.raft.ExpectJoinerKey(id, identity.PublicKey)
	if err := n.raft.AddJoiner(id, addr); err != nil {
		return MembershipOutcome{}, fmt.Errorf("joining %s: %w", id, err)
	}
	// The range the joiner declared travels in REGISTER_MEMBER, so a finalize that commits between
	// this ask and the registration refuses the registration instead of leaving a member that
	// cannot run the cluster's version (text F8).
	_, err = n.raft.RegisterJoiner(cluster.JoinRequest{Member: member, RaftAddr: addr, PlacingSet: fullPlacingSet(), Range: identity.Range})
	n.raft.EndJoin(id)
	if err != nil {
		return MembershipOutcome{}, fmt.Errorf("joining %s: %w", id, err)
	}
	n.topology.Refresh()
	return n.finishJoin(ctx, id, addr, registerOnly)
}

// joinStaleIncarnation refuses a node that asks to join under the id of a removed member with an
// incarnation that is not newer than the removed row's: the registration would be refused, and an
// older start of the same ring directory is the cause to fix.
func joinStaleIncarnation(id, addr string, got, removed int64) error {
	return filled(cluster.CodeConflict,
		"cannot join <node>@<addr>: the node at <addr> reports incarnation <got>, not newer than the <removed> the cluster held for the removed <node>. Nothing was changed. "+
			"Start <node> on an empty ring directory (a directory that ran as <node> before is not new), then run 'join <node>@<addr> --key-id <key id>' again",
		"<node>", id, "<addr>", addr, "<got>", strconv.FormatInt(got, 10), "<removed>", strconv.FormatInt(removed, 10))
}

// vouchForCutJoin marks ask as one for a node this cluster sent its own Raft state: this leader added
// it a moment ago and the registration was refused or cut (BUG-0971), or the library's latest Raft
// configuration, which this node reads and which may not be committed yet, still names it. Such a
// node holds state, has no row and is probably not a stranger, so the repeated join resumes at the
// registration. What the vouch relaxes is only the "holds state, no row" refusal; the identity reply
// is still judged for the cluster it names, its address, its range and the nonce. A cut join is held
// to the key the first attempt saw, so another machine on that address is not vouched for, and an
// entry with no key never vouches. The memory is this process's: after a leader change or restart
// the new leader's orphan sweep removes the cut nonvoter and the repeat is refused as before, which
// is a known limit. A node in neither book is judged as before and refused when it holds state.
func (n *Node) vouchForCutJoin(id string, ask *identityAsk) error {
	if cutKey, cut := n.raft.CutJoin(id); cut && cutKey != "" {
		if ask.keyID != "" && ask.keyID != cutKey {
			return nil
		}
		ask.vouched = true
		if ask.keyID == "" {
			ask.keyID = cutKey
		}
		return nil
	}
	configured, err := n.raft.Configured(id)
	if err != nil {
		return fmt.Errorf("joining %s: reading the raft configuration: %w", id, err)
	}
	ask.vouched = configured
	return nil
}

// checkJoinerRange asks the node at id and addr who it is and refuses it when its range does not
// overlap this leader's. It is for the path of a known joining row, which has no identity ask of
// its own. The ask admits the node (BUG-0870 guard) only when it is not a voter in the committed voters
// list nor in the library's configuration: a joining row can already vote (promoted, not yet
// activated), and a voter that holds no Raft state lost the log it voted with, so caught up it would
// have forgotten its term and vote. Such a voter is refused.
func (n *Node) checkJoinerRange(ctx context.Context, id, addr string) error {
	// Both books: PromoteWithin changes the library's configuration before it commits SET_VOTERS, so
	// in between only the library counts the node (review round 2, A-1).
	configured, err := n.raft.ConfiguredVoter(id)
	if err != nil {
		return fmt.Errorf("joining %s: reading the raft configuration: %w", id, err)
	}
	voter := configured || slices.Contains(n.raft.State().Voters, id)
	identity, err := n.askIdentity(ctx, id, addr, identityAsk{registered: true, joining: true, admit: !voter})
	if err != nil {
		return err
	}
	if voter && !identity.HoldsRaftState {
		return voterLostItsState(id, addr)
	}
	return nil
}

// fullPlacingSet is the placing set a registration carries: every slot. On a cluster that holds
// data the joiner's pairs come from the seeding gates, not from this field. The FSM validates its size and stores no copy.
func fullPlacingSet() []byte {
	set := make([]byte, 1024)
	for i := range set {
		set[i] = 0xFF
	}
	return set
}

// joinSteps is what is left to do for a registered member.
type joinSteps struct{ promote, activateWitness, activate bool }

// joinStepsFor is the work a join still owes a member row. Only a joining row owes any: the order
// is promote, then activate, so an active row means the promotion was already attempted, and a
// repeat of a completed join must not take a voter slot or commit anything.
func joinStepsFor(row cluster.Member) joinSteps {
	if row.State != cluster.MemberJoining {
		return joinSteps{}
	}
	return joinSteps{promote: true, activateWitness: row.Witness, activate: !row.Witness}
}

// finishJoin runs the steps after the registration: the voter slot, a witness's activation at once,
// and the activation of a data joiner whose placing set is empty. Each is idempotent, so a retry
// that finds a half-finished join completes it. It answers from the committed row.
func (n *Node) finishJoin(ctx context.Context, id, addr string, registerOnly bool) (MembershipOutcome, error) {
	state, row, err := n.completeJoin(ctx, id, joinMode{registerOnly: registerOnly})
	if err != nil {
		return MembershipOutcome{}, err
	}
	return joinOutcome(state, row, addr, n.cfg.Voters), nil
}

// joinMode says which statement a completeJoin serves. registerOnly stops after the registration;
// replace marks replace-node, whose promotion is never deferred (admission D-4: replacing a dead voter
// must not dip the voter count for the length of a seed).
type joinMode struct{ registerOnly, replace bool }

// completeJoin is finishJoin's work; it returns the committed state and row it read last, for the
// statement's own line (join's, or replace-node's).
//
// The vote rule: a data joiner that fills an empty voter seat votes on
// admission when that makes the voter count odd (2 to 3, 4 to 5), and only once it is active when it
// would make it even (1 to 2, 3 to 4 with five seats). Until then the node holds no data and its vote
// would put a member that cannot answer into the majority. A witness holds none and is never deferred.
func (n *Node) completeJoin(ctx context.Context, id string, mode joinMode) (cluster.ClusterState, cluster.Member, error) {
	gone := func() (cluster.ClusterState, cluster.Member, error) {
		return cluster.ClusterState{}, cluster.Member{}, fmt.Errorf("joining %s: its member row is gone, so the join did not complete; run 'nodes' and retry the join", id)
	}
	row, registered := reconcileMember(n.raft.State(), id)
	if !registered {
		// Unreachable after a committed REGISTER_MEMBER, but a row removed in between must not be
		// answered as a join that completed.
		return gone()
	}
	steps := joinStepsFor(row)
	if mode.registerOnly {
		steps = joinSteps{}
	}
	deferred := false
	if steps.promote {
		var err error
		if deferred, err = n.voteWaitsForActivation(id, row, mode); err != nil {
			return cluster.ClusterState{}, cluster.Member{}, fmt.Errorf("joining %s: %w", id, err)
		}
	}
	if steps.promote && !deferred {
		if _, err := n.raft.PromoteWithin(id, n.cfg.Voters); err != nil {
			var full *cluster.VoterCapError
			if !errors.As(err, &full) {
				return cluster.ClusterState{}, cluster.Member{}, fmt.Errorf("joining %s: %w", id, err)
			}
		}
	}
	if steps.activateWitness {
		if err := n.setMemberState(ctx, id, "active"); err != nil {
			return cluster.ClusterState{}, cluster.Member{}, fmt.Errorf("joining %s: %w", id, err)
		}
	}
	if steps.activate {
		if err := n.activateAfterRegistration(ctx, id); err != nil {
			return cluster.ClusterState{}, cluster.Member{}, err
		}
	}
	if deferred {
		// Nothing was left to pull, so the joiner is already active: its vote is due now.
		n.promoteActiveJoiner(ctx, id)
	}
	n.topology.Refresh()
	state := n.raft.State()
	row, registered = reconcileMember(state, id)
	if !registered {
		return gone()
	}
	return state, row, nil
}

// voteWaitsForActivation is the parity test of the vote rule: true when promoting the data joiner id
// now would fill an empty voter seat and make the voter count even. A full set of seats is not a
// wait: the promotion is attempted and refused, and the joiner stays a data member with no vote. A
// joiner that already votes, a witness and a replaced node never wait.
func (n *Node) voteWaitsForActivation(id string, row cluster.Member, mode joinMode) (bool, error) {
	if mode.replace || row.Witness {
		return false, nil
	}
	count, voter, err := n.raft.VoterCount(id)
	if err != nil {
		return false, fmt.Errorf("counting the voters: %w", err)
	}
	if voter {
		return false, nil
	}
	return voteIsDeferred(count, n.cfg.Voters), nil
}

// voteIsDeferred is the parity test of the vote rule, on the count of voters before the promotion: a
// vote waits for the activation when one more voter fits under limit (0 is no limit) and would make
// the count even, which is when the count now is odd. Parity decides at admission only:
// once a member is active and holds no vote it is given one whenever
// a seat is free (seatIsFree), whatever the count has become since, because a witness or another
// joiner admitted meanwhile changes the parity and would otherwise strand it. A member left without a
// vote because the seats were full is therefore given one when a seat frees, and an operator who
// raises cluster.voters gives one non-voting member its vote.
func voteIsDeferred(count, limit int) bool {
	return count%2 == 1 && seatIsFree(count, limit)
}

// seatIsFree is whether one more voter fits under limit (0 is no limit).
func seatIsFree(count, limit int) bool {
	return limit == 0 || count < limit
}

// promotionBackoff is how long the retry leaves a member that did not answer alone: the ask costs
// the leader up to joinerLivenessTimeout and holds the membership slot while it waits.
const promotionBackoff = 5 * time.Second

// joinerLivenessTimeout bounds the ask that proves a member answers before the leader votes it in.
const joinerLivenessTimeout = 3 * time.Second

// joinerAnswers reports whether the member at addr answers the leader now. The library counts a new
// voter for quorum from the moment its configuration entry is appended, so a promotion of a member
// that is down would put a voter that cannot answer into the majority, one more for every founder
// that then fails. It is an ask of the member itself: the failure detector is off in some
// deployments and never probes a member it has not been told to.
func (n *Node) joinerAnswers(ctx context.Context, id, addr string) bool {
	askCtx, cancel := context.WithTimeout(ctx, joinerLivenessTimeout)
	defer cancel()
	_, err := n.askIdentity(askCtx, id, addr, identityAsk{registered: true})
	return err == nil
}

// promoteActiveJoiner gives an active data member its vote when one is due (promoteIfDue): the second
// half of the vote rule, for a joiner whose vote waited for its activation. A failure is reported and
// left to the leader's retry (retryJoinerPromotions), because PromoteWithin can be refused on an
// ordinary disk. It returns false when the member did not answer.
func (n *Node) promoteActiveJoiner(ctx context.Context, id string) (answered bool) {
	answered, err := n.promoteIfDue(ctx, id)
	if err != nil {
		n.cl.report(err)
	}
	return answered
}

// promoteIfDue promotes id when it is an active data member with no vote, a seat is free under
// cluster.voters (seatIsFree, from the Raft configuration), and the member answers. Anything else is
// not due, and is not an error. The member is asked first: a member that does not answer costs no Raft
// entry, where the barrier that counts the voters is an fsynced, replicated one. answered is false only
// when the ask failed.
func (n *Node) promoteIfDue(ctx context.Context, id string) (answered bool, err error) {
	state := n.raft.State()
	row, member := reconcileMember(state, id)
	if !member || row.Witness || row.State != cluster.MemberActive || slices.Contains(state.Voters, id) {
		return true, nil
	}
	if !n.joinerAnswers(ctx, id, row.DataAddr) {
		return false, nil
	}
	count, voter, err := n.raft.VoterCount(id)
	if err != nil {
		return true, fmt.Errorf("counting the voters before promoting %s: %w", id, err)
	}
	if voter || !seatIsFree(count, n.cfg.Voters) {
		return true, nil
	}
	if hook := n.cl.opts.BeforeJoinerPromotion; hook != nil {
		if err := hook(id); err != nil {
			return true, fmt.Errorf("promoting %s after its activation: %w", id, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return true, nil // the node is closing: leave the configuration alone
	}
	if _, err := n.raft.PromoteWithin(id, n.cfg.Voters); err != nil {
		var full *cluster.VoterCapError
		if errors.As(err, &full) {
			return true, nil
		}
		return true, fmt.Errorf("promoting %s after its activation: %w", id, err)
	}
	n.topology.Refresh()
	return true, nil
}

// retryJoinerPromotions is the leader's own retry of a promotion that failed after the activation, and
// the way a free seat reaches an active member that holds no vote. It looks at the committed state and
// the configuration first and appends nothing while nothing is due: no active member without a vote,
// or no free seat, which is the usual case. Only then does it take the membership slot (without
// waiting, so it never fights a statement) and promote through promoteIfDue, which asks the member
// and then counts again with a barrier. A member that does not answer is left alone for
// promotionBackoff. It stops between candidates when ctx ends.
func (n *Node) retryJoinerPromotions(ctx context.Context) {
	if ctx.Err() != nil || !n.raft.IsLeader() || n.cfg.Voters == 0 || n.cl.opts.HoldPromotionRetry {
		return
	}
	candidates := n.unvotedActiveMembers()
	if len(candidates) == 0 {
		return
	}
	count, _, err := n.raft.VoterCountNow(candidates[0])
	if err != nil {
		n.cl.report(fmt.Errorf("counting the voters to retry a promotion: %w", err))
		return
	}
	if !seatIsFree(count, n.cfg.Voters) {
		return
	}
	select {
	case n.cl.membershipSlot <- struct{}{}:
		defer n.cl.membershipDone()
	default:
		return
	}
	for _, id := range candidates {
		if ctx.Err() != nil {
			return
		}
		if n.cl.promotionSilent[id].After(time.Now()) {
			continue
		}
		if !n.promoteActiveJoiner(ctx, id) {
			if n.cl.promotionSilent == nil {
				n.cl.promotionSilent = map[string]time.Time{}
			}
			n.cl.promotionSilent[id] = time.Now().Add(promotionBackoff)
		}
	}
}

// unvotedActiveMembers lists the active data members the committed voters do not include.
func (n *Node) unvotedActiveMembers() []string {
	state := n.raft.State()
	var ids []string
	for _, member := range state.Members {
		if member.State == cluster.MemberActive && !member.Witness && !slices.Contains(state.Voters, member.ID) {
			ids = append(ids, member.ID)
		}
	}
	return ids
}

// joinOutcome answers a join from the committed row: its registration position, never the current one.
func joinOutcome(state cluster.ClusterState, row cluster.Member, addr string, voters int) MembershipOutcome {
	return MembershipOutcome{Epoch: state.Epoch, StateSeq: row.JoinedStateSeq, Result: joinLine(state, row, addr, voters)}
}

// activateAfterRegistration activates a data joiner at once when nothing is left to seed. A joiner
// with pairs to pull is left joining: it asks to be activated when they are ready (plan section 3.6).
func (n *Node) activateAfterRegistration(ctx context.Context, id string) error {
	var err error
	for range activationRetries {
		if err = n.Activate(ctx, id); err == nil || errors.Is(err, ErrStillSeeding) {
			return nil
		}
		if !retryableActivation(err) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("activating %s: %w", id, err)
}

// retryableActivation is true for a refusal that says only that something else committed first.
func retryableActivation(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeStateMoved
}

// joinLine is the one line a join answers with (plan section 5, queries section 8). A joiner
// that holds a vote says nothing of voting; one without says why.
func joinLine(state cluster.ClusterState, row cluster.Member, addr string, voters int) string {
	line := joinLineBase(state, row, addr, voters)
	if row.State != cluster.MemberJoining || row.Witness {
		return line
	}
	// A joiner on a cluster holding data has pairs to pull; replace-node says the same (replaceOutcome).
	if gap := activationGap(state, row.ID); gap.Total > 0 {
		active := ""
		if !strings.Contains(line, "then active") {
			active = " and is active when it holds them all"
		}
		line += fmt.Sprintf(". It will hold %d pairs (%d ready now)%s. Run 'status seeding' on %s to follow it; this version has no cancel", gap.Total, gap.Total-gap.Missing, active, row.ID)
	}
	return line
}

// joinLineBase is joinLine without the progress sentence.
func joinLineBase(state cluster.ClusterState, row cluster.Member, addr string, voters int) string {
	voter := slices.Contains(state.Voters, row.ID)
	subject := fmt.Sprintf("%s@%s", row.ID, addr)
	switch {
	case row.State == cluster.MemberDown || row.State == cluster.MemberDead:
		// BUG-0870: a join is what an operator tries first for a member that lost its data.
		return fmt.Sprintf("%s is a member at %s: %s (epoch %d). ", row.ID, addr, row.State, state.Epoch) +
			strings.NewReplacer("<node>", row.ID, "<addr>", addr).Replace("If it lost its data, start it again on an empty ring directory and run 'replace-node <node> --with <node>@<addr>'")
	case row.State != cluster.MemberJoining && row.State != cluster.MemberActive:
		return fmt.Sprintf("%s is a member at %s: %s (epoch %d)", row.ID, addr, row.State, state.Epoch)
	case row.Witness && voter:
		return fmt.Sprintf("Added %s as a witness: it votes and holds no documents (epoch %d)", subject, state.Epoch)
	case row.Witness:
		return fmt.Sprintf("Added %s as a witness: it holds no documents (not a voter: the cluster already has its %d voters) (epoch %d)", subject, voters, state.Epoch)
	case voter:
		return fmt.Sprintf("Added %s as a member: joining, then active when it holds the slots it will own (epoch %d)", subject, state.Epoch)
	}
	if voters == 0 || len(state.Voters) < voters {
		// A seat is free and the vote waits (the vote rule, ruling 4): for the activation while the row
		// is joining, for the leader's retry once it is active.
		if row.State == cluster.MemberActive {
			return fmt.Sprintf("Added %s as a member: active, and the leader gives it its vote as soon as it can (epoch %d)", subject, state.Epoch)
		}
		return fmt.Sprintf("Added %s as a member: joining, and it votes once it is active (epoch %d)", subject, state.Epoch)
	}
	return fmt.Sprintf("Added %s as a member: joining (not a voter: the cluster already has its %d voters) (epoch %d)", subject, voters, state.Epoch)
}

// promoteOnLeader makes id a voter, or reports that it already is.
func (n *Node) promoteOnLeader(ctx context.Context, id string) (MembershipOutcome, error) {
	before := n.raft.State()
	already := slices.Contains(before.Voters, id)
	promoted, err := n.raft.PromoteWithin(id, n.cfg.Voters)
	if err != nil {
		return MembershipOutcome{}, err
	}
	n.topology.Refresh()
	state := n.raft.State()
	line := fmt.Sprintf("Promoted %s: it now votes (%d voters) (epoch %d)", id, len(state.Voters), state.Epoch)
	if already {
		line = fmt.Sprintf("%s already votes (%d voters) (epoch %d)", id, len(state.Voters), state.Epoch)
	}
	return MembershipOutcome{Epoch: state.Epoch, StateSeq: promoted.StateSeq, Result: line}, nil
}

// activateOnLeader is the ask to activate: a joining member (plan section 3.6), or a member
// committed down that asks to come back (BUG-0754); the gate is the joiner's for a joining member
// and the member's own selfPairsReady for a down one.
func (n *Node) activateOnLeader(ctx context.Context, id string) (MembershipOutcome, error) {
	before := n.raft.State()
	row, member := reconcileMember(before, id)
	if !member {
		return MembershipOutcome{}, filled(cluster.CodeNotFound,
			"node <node> has not joined this cluster, so there is nothing to activate. Run 'join <node>@<addr>' on any member first", "<node>", id, "<addr>", "<host:port>")
	}
	switch row.State {
	case cluster.MemberJoining, cluster.MemberDown:
	default:
		// Only a joining or a down member is activated; a repeat ask commits nothing and answers the facts.
		return MembershipOutcome{Epoch: before.Epoch, StateSeq: before.StateSeq, Result: fmt.Sprintf("%s is already %s (epoch %d)", id, row.State, before.Epoch)}, nil
	}
	if err := n.activateAfterRegistrationStrict(ctx, id); err != nil {
		return MembershipOutcome{}, err
	}
	if row.State == cluster.MemberJoining {
		// A joiner whose vote waited for this activation votes now; a failure is the leader's retry's.
		n.promoteActiveJoiner(ctx, id)
	}
	n.topology.Refresh()
	state := n.raft.State()
	return MembershipOutcome{Epoch: state.Epoch, StateSeq: state.StateSeq, Result: fmt.Sprintf("Activated %s (epoch %d)", id, state.Epoch)}, nil
}

// activateAfterRegistrationStrict is activateAfterRegistration that reports a joiner still seeding.
func (n *Node) activateAfterRegistrationStrict(ctx context.Context, id string) error {
	var err error
	for range activationRetries {
		if err = n.Activate(ctx, id); err == nil {
			return nil
		}
		if !retryableActivation(err) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if errors.Is(err, ErrStillSeeding) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: err.Error()}
	}
	return fmt.Errorf("activating %s: %w", id, err)
}

// checkJoinAddress is validateClusterReachability for a join: a loopback or link-local address
// is refused when the cluster has a member on another machine, because that member could not
// dial it.
func checkJoinAddress(id, addr string, state cluster.ClusterState) error {
	if zone := addressZone(addr); zone != "" {
		return filled(cluster.CodeInvalidArgument,
			"cannot join <node>@<addr>: the address \"<addr>\" names a network zone (<zone>), which no other machine can use, so its peers could not dial <node> there. "+
				"Advertise a routable address of <node> instead, for example 192.0.2.1:4433: set HOARDDB_CLUSTER_ADVERTISE on <node> to it, restart <node>, then run 'join <node>@<host:port>'",
			"<node>", id, "<addr>", addr, "<zone>", zone)
	}
	if !reachableOnlyLocally(addr) {
		return loopbackVoterRefusal(id, addr, state)
	}
	for _, member := range state.Members {
		if member.State == cluster.MemberRemoved {
			continue // a removed member's address is no machine of this cluster
		}
		if !reachableOnlyLocally(member.DataAddr) {
			return filled(cluster.CodeInvalidArgument,
				"cannot join <node>@<addr>: <addr> is a loopback or link-local address, and <remote> (<remoteaddr>) is on another machine, so its peers could not dial <node> there. "+
					"Set HOARDDB_LISTEN (and HOARDDB_CLUSTER_ADVERTISE if it listens on every interface) on <node> to the address the other nodes dial, restart it, then run 'join <node>@<host:port>'",
				"<node>", id, "<addr>", addr, "<remote>", member.ID, "<remoteaddr>", member.DataAddr)
		}
	}
	return nil
}

// loopbackVoterRefusal is N1 (cluster-always-on spec 3.3): a routable joiner meets a voter committed
// at an address only that voter's own machine can use, which the joiner could not dial back. The
// founder of a zero-config cluster is that voter. Nothing is committed; the repair is the voter's
// own restart with an address (a sole member updates its own row and seat), and for a cluster of
// several members, whose members keep their addresses in this release, a replace-node.
func loopbackVoterRefusal(id, addr string, state cluster.ClusterState) error {
	var local *cluster.Member
	for i, member := range state.Members {
		if slices.Contains(state.Voters, member.ID) && reachableOnlyLocally(member.DataAddr) {
			local = &state.Members[i]
			break
		}
	}
	if local == nil {
		return nil
	}
	_, founderPort, _ := net.SplitHostPort(local.DataAddr)
	others := 0
	for _, member := range state.Members {
		if member.State != cluster.MemberRemoved {
			others++
		}
	}
	if others > 1 {
		return filled(cluster.CodeInvalidArgument,
			"cannot join <node>@<addr>: member <founder> is committed at <founderaddr>, an address only that machine can use, so <node> could not dial it back. Nothing was changed. "+
				"A member keeps its address in this release: run 'replace-node <founder> --with <founder>@<host:port>' from another member, with an address of <founder> that other machines can reach, then run 'join <node>@<addr>' again",
			"<node>", id, "<addr>", addr, "<founder>", local.ID, "<founderaddr>", local.DataAddr)
	}
	return filled(cluster.CodeInvalidArgument,
		"cannot join <node>@<addr>: this node (<founder>) is committed at <founderaddr>, an address only this machine can use, so <node> could not dial it back. Nothing was changed. "+
			"On <founder> set HOARDDB_CLUSTER_ADVERTISE=<this machine's address>:<port>, HOARDDB_LISTEN to an address it listens on (for example 0.0.0.0:<port>), and HOARDDB_TCP_LISTEN (or HOARDDB_TCP_ADVERTISE behind NAT) to the address drivers use, "+
			"restart it (it updates its own address while it is the only member), then run 'join <node>@<addr>' again",
		"<node>", id, "<addr>", addr, "<founder>", local.ID, "<founderaddr>", local.DataAddr, "<port>", founderPort)
}

// reachableOnlyLocally reports whether addr names loopback or a link-local address, which no
// other machine can dial. A name is trusted: it may resolve to any interface.
func reachableOnlyLocally(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	// A zone names an interface of the committing host; the address itself is what decides.
	host, _, _ = strings.Cut(host, "%")
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || ip.IsLinkLocalUnicast())
}

// addressZone returns the zone of a host:port address ("%eth0" in "[fe80::1%eth0]:4433"), or ""
// when the host has none. net.ParseIP rejects a zoned host, so the reachability test cannot see it.
func addressZone(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}
	if i := strings.IndexByte(host, '%'); i >= 0 {
		return host[i:]
	}
	return ""
}

// joinRefusedWhileAnotherSeeds refuses a join of a new data node while a different member is still
// pulling its pairs: two joiners seeding at once can leave a retired copy
// waiting for a confirmation that does not come (the two-joiner bug), so one join runs at
// a time while data moves. A joiner with nothing left to pull is about to activate and does not
// count. The repeat of the same node never reaches this check: a known row is answered first.
func joinRefusedWhileAnotherSeeds(id, addr string, state cluster.ClusterState) error {
	for _, member := range state.Members {
		if member.ID == id || member.State != cluster.MemberJoining || member.Witness {
			continue
		}
		gap := activationGap(state, member.ID)
		if gap.Missing == 0 {
			continue
		}
		return filled(cluster.CodeInvalidArgument,
			"cannot join <node>@<addr>: <other> is still seeding, with <ready> of its <total> pairs ready, and one join runs at a time while data moves. Nothing was changed. "+
				"Run 'status seeding' on <other> to follow it, and when <other> is active run 'join <node>@<host:port> --key-id <key id>' again",
			"<node>", id, "<addr>", addr, "<other>", member.ID, "<ready>", strconv.Itoa(gap.Total-gap.Missing), "<total>", strconv.Itoa(gap.Total))
	}
	return nil
}

// joinRefusedAtRF1 refuses a data-member join while any database keeps one copy:
// at replication factor 1 every slot that moves to the joiner is an ownership change whose old
// owner is the only old copy, and its retired answer never counts toward the handoff's quorum
// (Handoff.Target), so the slot never opens on the joiner. It stays until that handoff is fixed. It returns nil when no database is at replication factor 1.
func joinRefusedAtRF1(id, addr string, databases []cluster.Database) error {
	single := rf1Databases(databases)
	if len(single) == 0 {
		return nil
	}
	if memory := memoryDatabases(databases); len(memory) > 0 {
		return filled(cluster.CodeInvalidArgument,
			"cannot join <node>@<addr>: memory database <memory> keeps one copy and cannot take a second one (a memory database is refused any factor above 1), and this build cannot hand the only copy of a slot over to a joining node. Nothing was changed. "+
				"drop database is not available yet, so a cluster with a memory database cannot add a data node in this release: dump the databases you keep with hoarddb dump, start the cluster you want with the nodes it needs, and restore them there with hoarddb restore, leaving the memory database out",
			"<node>", id, "<addr>", addr, "<memory>", memory[0])
	}
	return filled(cluster.CodeInvalidArgument,
		"cannot join <node>@<addr>: <subject> one copy of each document (replication factor 1), and this build cannot hand the only copy of a slot over to a joining node: every slot that moved to <node> would stop answering. Nothing was changed. "+
			"Give <them> a second copy first with 'alter database <db> { replication_factor: <n> }', then run the join again, or wait for a later build that moves the slots of a database at replication factor 1.",
		"<node>", id, "<addr>", addr, "<subject>", rf1Subject(single), "<them>", rf1Them(single), "<db>", single[0], "<n>", "2")
}

// activationRefusedAtRF1 is joinRefusedAtRF1 at the activation gate (BUG-0933): the activation is
// what ranks a member and moves slots to it, and a member can be joining when a database at
// replication factor 1 is created (a join cut short after its registration on an empty cluster),
// so the join statement's refusal alone does not cover it. It returns nil for a member whose
// activation moves no slot of such a database away from its only copy: a witness holds none, a
// member that is not joining is not activated by this gate, and a member that was ranked before
// (JoinedEpoch is stamped at the first ranking and never cleared) is a replace-node under its own
// id, whose activation at replication factor 1 is the --accept-loss path (BUG-0870 R4) and not
// this refusal's. One pass over the committed databases, O(databases).
func activationRefusedAtRF1(member cluster.Member, databases []cluster.Database) error {
	if member.State != cluster.MemberJoining || member.Witness || member.JoinedEpoch != 0 {
		return nil
	}
	single := rf1Databases(databases)
	if len(single) == 0 {
		return nil
	}
	if memory := memoryDatabases(databases); len(memory) > 0 {
		return filled(cluster.CodeInvalidArgument,
			"cannot activate <node>: memory database <memory> keeps one copy and cannot take a second one (a memory database is refused any factor above 1), and this build cannot hand the only copy of a slot over to a joining node. Nothing was changed: <node> stays joining and holds no slot, and every document stays where it is. "+
				"drop database is not available yet, so this cluster cannot activate a data node in this release: dump the databases you keep with hoarddb dump, start the cluster you want with the nodes it needs, and restore them there with hoarddb restore, leaving the memory database out",
			"<node>", member.ID, "<memory>", memory[0])
	}
	return filled(cluster.CodeInvalidArgument,
		"cannot activate <node>: <subject> one copy of each document (replication factor 1), and this build cannot hand the only copy of a slot over to a joining node: every slot that moved to <node> would stop answering. Nothing was changed: <node> stays joining and holds no slot, and every document stays where it is. "+
			"Give <them> a second copy with 'alter database <db> { replication_factor: <n> }'; <node> is then activated once it holds its pairs, with no other step. Or wait for a later build that moves the slots of a database at replication factor 1.",
		"<node>", member.ID, "<subject>", rf1Subject(single), "<them>", rf1Them(single), "<db>", single[0], "<n>", "2")
}

// memoryDatabases names the memory databases: they keep one copy by definition and refuse any factor above 1.
func memoryDatabases(databases []cluster.Database) []string {
	var memory []string
	for _, database := range databases {
		if database.Storage == cluster.StorageMemory {
			memory = append(memory, database.Name)
		}
	}
	return memory
}

// rf1Databases names every database that keeps one copy, in committed order.
func rf1Databases(databases []cluster.Database) []string {
	var single []string
	for _, database := range databases {
		if database.RF == 1 {
			single = append(single, database.Name)
		}
	}
	return single
}

// rf1Them is the object of "Give ... a second copy": "it" for one database, "each of them" for several.
func rf1Them(single []string) string {
	if len(single) == 1 {
		return "it"
	}
	return "each of them"
}

// rf1Subject is the RF 1 refusals' subject: `database "app" keeps` or `databases "app", "logs" keep`.
func rf1Subject(single []string) string {
	if len(single) == 1 {
		return fmt.Sprintf("database %q keeps", single[0])
	}
	quoted := make([]string, len(single))
	for i, name := range single {
		quoted[i] = strconv.Quote(name)
	}
	return "databases " + strings.Join(quoted, ", ") + " keep"
}

func witnessFlagDisagrees(id, addr string, asked bool) error {
	as, is := "member", "witness"
	if asked {
		as, is = "witness", "member"
	}
	return filled(cluster.CodeInvalidArgument,
		"cannot join <node>@<addr> as a <as>: <node> is configured as a <is> (cluster.witness on <node>). "+
			"Run 'join <node>@<addr>' without the flag, or change cluster.witness on <node> and restart it",
		"<node>", id, "<addr>", addr, "<as>", as, "<is>", is)
}

// witnessRowDisagrees is J3 for the flag: the id is registered as a data member and the statement
// asks for a witness. (The reverse is not refused: a plain join is the CLI's only form, and it
// repeats a witness join.)
func witnessRowDisagrees(id, addr string) error {
	return filled(cluster.CodeConflict,
		"node <node> is already registered as a member, not a witness, so it cannot be joined as a witness at <addr>. "+
			"Run 'nodes' to see it; a node's role is fixed when it joins, so repeat the plain 'join <node>@<addr>'",
		"<node>", id, "<addr>", addr)
}

func idTaken(id, existing, addr string) error {
	return filled(cluster.CodeConflict,
		"node <node> is already a member at <existing>, so it cannot be joined again at <typed>. "+
			"Run 'nodes' to see it; a member keeps its address in this release, so start <node> at <existing>, and if it lost its data run 'replace-node <node> --with <node>@<addr>'. "+
			"If <typed> is a different machine that took the name <node> from its host name, set HOARDDB_NODE_ID=<a unique name> on it, restart it, and join it under that name",
		"<node>", id, "<existing>", existing, "<typed>", addr, "<addr>", existing)
}

// ---- forwarding (plan section 2) ---------------------------------------------------------

// membershipRelayCall bounds one forwarded attempt: a join waits on a dial and several commits.
const membershipRelayCall = 45 * time.Second

// forwardMembership hands the command to the leader, once, and retries once with the leader a
// NOT_LEADER answer names. The request id is reused on the retry, so a repeat after a lost reply
// is answered from the leader's ledger or, past it, by idempotence by content.
func (n *Node) forwardMembership(ctx context.Context, request transport.MembershipRelay) (MembershipOutcome, error) {
	if _, err := entropy.Read(request.RequestID[:]); err != nil {
		return MembershipOutcome{}, fmt.Errorf("drawing the request id of a membership command: %w", err)
	}
	cmd := request.Cmd
	hint := ""
	var last error
	for attempt := 0; attempt < 2; attempt++ {
		leader := hint
		if leader == "" {
			leader = n.raft.Leader()
		}
		if leader == "" {
			return MembershipOutcome{}, noLeaderWithinOneHop(cmd, "")
		}
		if leader == n.cfg.NodeID {
			return n.membershipOnLeader(ctx, request)
		}
		callCtx, cancel := context.WithTimeout(ctx, membershipRelayCall)
		reply, err := n.cl.ctrl.RelayMembership(callCtx, leader, request)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return MembershipOutcome{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
					"%s did not finish before its time ran out, and it may have run on the leader (%s). Do not run it again yet: run 'nodes' to see the members and check first", membershipName(cmd), leader)}
			}
			last, hint = err, ""
			continue
		}
		switch reply.Status {
		case transport.MembershipDone:
			n.awaitLocalApply(ctx, int64(reply.StateSeq))
			return MembershipOutcome{Epoch: int64(reply.Epoch), StateSeq: int64(reply.StateSeq), Result: reply.Result}, nil
		case transport.MembershipRefused:
			return MembershipOutcome{}, &cluster.Error{Code: cluster.Code(reply.Code), Message: reply.Message}
		case transport.MembershipNotLeader:
			last, hint = fmt.Errorf("%s is not the leader", leader), reply.Leader
			if hint == "" {
				return MembershipOutcome{}, noLeaderWithinOneHop(cmd, "")
			}
		default:
			last, hint = fmt.Errorf("the leader %s could not tell whether the command committed in time", leader), ""
		}
	}
	return MembershipOutcome{}, noLeaderWithinOneHop(cmd, fmt.Sprint(last))
}

// noLeaderWithinOneHop is F1.
func noLeaderWithinOneHop(cmd byte, cause string) error {
	why := "no leader is elected"
	if cause != "" {
		why = "the leader it knows did not take the command (" + cause + ")"
	}
	return membershipRefusal(cluster.CodeUnavailable,
		"%s could not reach the Raft leader: this node is not the leader and %s. Nothing was changed. "+
			"Run 'nodes' to see who leads, then retry; the statement runs on any member and is forwarded to the leader", membershipName(cmd), why)
}

// awaitLocalApply waits, briefly, until this node has applied the position the leader committed,
// so a statement entered here reads its own change.
func (n *Node) awaitLocalApply(ctx context.Context, stateSeq int64) {
	deadline := time.After(2 * time.Second)
	for n.raft.StateSeq() < stateSeq {
		select {
		case <-ctx.Done():
			return
		case <-deadline:
			return
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// membershipLedger is the leader's memory of answered forwarded commands, keyed by sender and
// request id: the relay ledger's shape for the membership kinds.
type membershipLedger struct {
	mu       sync.Mutex
	applied  map[relayKey]ledgerAnswer
	order    []relayKey
	inflight map[relayKey]*membershipCall
	replays  atomic.Int64
}

// ledgerAsk is what a request id was used for: a repeat under the same id must be the same ask, or
// the sender would be handed another command's stored answer.
type ledgerAsk struct {
	cmd        byte
	witness    bool
	acceptLoss bool
	node       string
	addr       string
	keyID      string
}

func askOf(req transport.MembershipRelay) ledgerAsk {
	return ledgerAsk{cmd: req.Cmd, witness: req.Witness, acceptLoss: req.AcceptLoss, node: req.NodeID, addr: req.DataAddr, keyID: req.KeyID}
}

type ledgerAnswer struct {
	ask   ledgerAsk
	reply transport.MembershipRelayReply
}

type membershipCall struct {
	done  chan struct{}
	ask   ledgerAsk
	reply transport.MembershipRelayReply
}

// errLedgerAskDiffers marks a request id reused for a different ask.
var errLedgerAskDiffers = errors.New("request id reused for a different membership command")

func (l *membershipLedger) begin(key relayKey, ask ledgerAsk) (stored transport.MembershipRelayReply, pending *membershipCall, owner bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if answer, ok := l.applied[key]; ok {
		if answer.ask != ask {
			return transport.MembershipRelayReply{}, nil, false, errLedgerAskDiffers
		}
		l.replays.Add(1)
		return answer.reply, nil, false, nil
	}
	if call, ok := l.inflight[key]; ok {
		if call.ask != ask {
			return transport.MembershipRelayReply{}, nil, false, errLedgerAskDiffers
		}
		l.replays.Add(1)
		return transport.MembershipRelayReply{}, call, false, nil
	}
	if l.inflight == nil {
		l.inflight = map[relayKey]*membershipCall{}
	}
	call := &membershipCall{done: make(chan struct{}), ask: ask}
	l.inflight[key] = call
	return transport.MembershipRelayReply{}, call, true, nil
}

func (l *membershipLedger) finish(key relayKey, call *membershipCall, reply transport.MembershipRelayReply) {
	l.mu.Lock()
	call.reply = reply
	delete(l.inflight, key)
	if reply.Status == transport.MembershipDone {
		if l.applied == nil {
			l.applied = map[relayKey]ledgerAnswer{}
		}
		l.order = append(l.order, key)
		l.applied[key] = ledgerAnswer{ask: call.ask, reply: reply}
		if len(l.order) > membershipLedgerCap {
			delete(l.applied, l.order[0])
			l.order = l.order[1:]
		}
	}
	l.mu.Unlock()
	close(call.done)
}

// MembershipReplays is how many forwarded membership commands this node answered from its ledger
// instead of running them again.
func (n *Node) MembershipReplays() int64 { return n.cl.membership.replays.Load() }

// serveMembershipRelay is the leader's side of MEMBERSHIP_RELAY. It never forwards: a node that
// does not lead answers NOT_LEADER with the leader it knows. The sender is the pinned identity of
// the handshake; it must be a committed member that is not dead, and an activation is taken only
// for the member that asks.
func (n *Node) serveMembershipRelay(ctx context.Context, from transport.Handshake, req transport.MembershipRelay) transport.MembershipRelayReply {
	if !n.raft.IsLeader() {
		return transport.MembershipRelayReply{Status: transport.MembershipNotLeader, Leader: n.raft.Leader()}
	}
	sender, member := reconcileMember(n.raft.State(), from.NodeID)
	if !member || sender.State == cluster.MemberDead || sender.State == cluster.MemberRemoved {
		return membershipRelayRefusal(cluster.CodePermissionDenied, "%s is not a live member of this cluster, so it may not hand the leader a membership command. Run the statement on a member", from.NodeID)
	}
	if req.Cmd == transport.MembershipActivate && req.NodeID != from.NodeID {
		return membershipRelayRefusal(cluster.CodePermissionDenied, "%s may ask to activate only itself, not %s. Run the statement on the member that should be activated", from.NodeID, req.NodeID)
	}
	key := relayKey{from: from.NodeID, id: req.RequestID}
	stored, call, owner, err := n.cl.membership.begin(key, askOf(req))
	if err != nil {
		return membershipRelayRefusal(cluster.CodeInvalidArgument,
			"request id %x from %s was already used for a different membership command. Nothing was changed. Run the statement again", req.RequestID, from.NodeID)
	}
	if call == nil {
		return stored
	}
	if !owner {
		select {
		case <-call.done:
			return call.reply
		case <-ctx.Done():
			return transport.MembershipRelayReply{Status: transport.MembershipNoQuorum}
		}
	}
	outcome, runErr := n.membershipOnLeader(ctx, req)
	reply := membershipReply(outcome, runErr)
	n.cl.membership.finish(key, call, reply)
	return reply
}

func membershipRelayRefusal(code cluster.Code, format string, args ...any) transport.MembershipRelayReply {
	return transport.MembershipRelayReply{Status: transport.MembershipRefused, Code: uint16(code), Message: fmt.Sprintf(format, args...)}
}

// membershipReply turns the outcome of a command run on the leader into the wire reply.
func membershipReply(outcome MembershipOutcome, err error) transport.MembershipRelayReply {
	var notLeader *cluster.NotLeaderError
	var refusal *cluster.Error
	switch {
	case err == nil:
		return transport.MembershipRelayReply{Status: transport.MembershipDone, Epoch: uint64(outcome.Epoch), StateSeq: uint64(outcome.StateSeq), Result: outcome.Result}
	case errors.As(err, &notLeader) && notLeader.Undecided:
		return transport.MembershipRelayReply{Status: transport.MembershipNoQuorum}
	case errors.As(err, &notLeader):
		return transport.MembershipRelayReply{Status: transport.MembershipNotLeader, Leader: notLeader.Leader}
	case errors.As(err, &refusal):
		return transport.MembershipRelayReply{Status: transport.MembershipRefused, Code: uint16(refusal.Code), Message: err.Error()}
	}
	return transport.MembershipRelayReply{Status: transport.MembershipRefused, Code: uint16(cluster.CodeUnavailable), Message: err.Error()}
}

// ---- the joiner's ask to be activated (plan section 3.6) ---------------------------------

// askActivation runs on the supervisor's step of a joiner or of a member committed down: when
// this node is joining or down and every pair of its placing set is ready, it asks the leader
// to activate it, and repeats until the committed state says active. A member that is itself
// the leader runs the same command on itself. The leader's gate is unchanged and decides; a
// member that is behind simply does not ask.
func (n *Node) askActivation(ctx context.Context) {
	c := n.cl
	if c.opts.HoldActivation || c.ctrl == nil {
		return
	}
	state := n.raft.State()
	self, member := reconcileMember(state, n.cfg.NodeID)
	if !member || !activationAskable(self) {
		return
	}
	now := time.Now().UnixNano()
	if last := c.lastActivationAsk.Load(); now-last < int64(activationAskEvery) || !c.lastActivationAsk.CompareAndSwap(last, now) {
		return
	}
	// The leader's gate would refuse the ask on the same committed rows, and keeps refusing until a
	// replication factor changes, so a held joiner does not ask, and says why once per hold rather
	// than every activationAskEvery (BUG-0933).
	if refusal := activationRefusedAtRF1(self, state.Databases); refusal != nil {
		if !c.activationHeld.Swap(true) {
			c.report(refusal)
		}
		return
	}
	c.activationHeld.Store(false)
	if !n.selfPairsReady(state) {
		return
	}
	leader := n.raft.Leader()
	if leader == "" {
		return
	}
	if leader == n.cfg.NodeID {
		n.activateSelfAsLeader(ctx)
		return
	}
	var requestID [transport.RelayRequestIDLen]byte
	if _, err := entropy.Read(requestID[:]); err != nil {
		c.report(fmt.Errorf("drawing the request id of an activation ask: %w", err))
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, membershipRelayCall)
	defer cancel()
	c.activationAsks.Add(1) // counted as sent: the leader may activate this node before the reply is back
	reply, err := c.ctrl.RelayMembership(callCtx, leader, transport.MembershipRelay{RequestID: requestID, Cmd: transport.MembershipActivate, NodeID: n.cfg.NodeID})
	switch {
	case err != nil:
		c.report(fmt.Errorf("asking %s to activate %s: %w", leader, n.cfg.NodeID, err))
	case reply.Status == transport.MembershipRefused && reply.Code == uint16(cluster.CodeUnavailable):
		// Unavailable may mean the leader's committed rows lack bits this node holds ready (the bits
		// it reported may never have committed), but it also covers another membership change still
		// running and a reply with no quorum. Deriving again is harmless in those cases: an unchanged
		// derive sends nothing, and the next ask is activationAskEvery away, so this is at most one
		// derive per ask.
		c.reporter.Rescan()
	case reply.Status == transport.MembershipRefused:
		// The ask went out before this node applied the database that holds it (a registration applied
		// ahead of the create database finds nothing to pull). The leader's refusal is the hold: record
		// it so the supervisor neither asks again nor reports the same hold a second time (BUG-0933).
		if reply.Code == uint16(cluster.CodeInvalidArgument) && c.activationHeld.Swap(true) {
			return
		}
		c.report(fmt.Errorf("%s refused to activate %s: %s", leader, n.cfg.NodeID, reply.Message))
	}
}

// activationAskable is true for the two states a member asks to leave: joining (a joiner that has pulled its pairs) and
// down (a member the cluster committed down that is back, BUG-0754). A witness never asks: it holds no pairs.
func activationAskable(member cluster.Member) bool {
	return !member.Witness && (member.State == cluster.MemberJoining || member.State == cluster.MemberDown)
}

// activateSelfAsLeader is the ask of a joining or down member that holds the leadership: there
// is no one to message, so it runs the leader's own handler. A leader that changed under the
// call is not an error; the next ask is activationAskEvery away.
func (n *Node) activateSelfAsLeader(ctx context.Context) {
	c := n.cl
	callCtx, cancel := context.WithTimeout(ctx, membershipRelayCall)
	defer cancel()
	c.activationAsks.Add(1)
	_, err := n.membershipOnLeader(callCtx, transport.MembershipRelay{Cmd: transport.MembershipActivate, NodeID: n.cfg.NodeID})
	var notLeader *cluster.NotLeaderError
	var refusal *cluster.Error
	switch {
	case err == nil, errors.As(err, &notLeader):
	case errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable:
		c.reporter.Rescan() // as in askActivation: a refusal for missing bits is a reason to report again
	default:
		c.report(fmt.Errorf("activating %s on itself as the leader: %w", n.cfg.NodeID, err))
	}
}

// ActivationAsks is how many times this node asked the leader to activate it.
func (n *Node) ActivationAsks() int64 { return n.cl.activationAsks.Load() }

// selfPairsReady is true when every pair of this joiner's placing set is ready on this node. With
// no database there is no pair, which is the whole of a join on an empty cluster.
func (n *Node) selfPairsReady(state cluster.ClusterState) bool {
	if len(state.Databases) == 0 {
		return true
	}
	table := reconcilePlacingTable(state, n.cfg.NodeID)
	slots := n.cl.seeding.Load().slotsView()
	for _, database := range state.Databases {
		for slot := range uint16(storage.SlotCount) {
			for _, copyOf := range table.Copies(slot, int(database.RF)) {
				if copyOf.ID == n.cfg.NodeID && slots.State(slot, uint64(database.ID)) != machine.SlotReady {
					return false
				}
			}
		}
	}
	return true
}

// ---- counters ---------------------------------------------------------------------------

// membershipCounter counts statements by command and outcome: the aggregate
// hoarddb_membership_commands_total{cmd,outcome}. There is no per-member or per-bucket series.
type membershipCounter struct {
	mu     sync.Mutex
	counts map[string]uint64
}

func (c *clusterParts) countMembership(cmd byte, err error) {
	if c == nil {
		return
	}
	outcome := "ok"
	if err != nil {
		outcome = "refused"
	}
	c.counter.mu.Lock()
	defer c.counter.mu.Unlock()
	if c.counter.counts == nil {
		c.counter.counts = map[string]uint64{}
	}
	c.counter.counts[membershipName(cmd)+"/"+outcome]++
}

// MembershipCommands is a copy of the statement counters, keyed "cmd/outcome".
func (n *Node) MembershipCommands() map[string]uint64 {
	if n.cl == nil {
		return nil
	}
	n.cl.counter.mu.Lock()
	defer n.cl.counter.mu.Unlock()
	out := make(map[string]uint64, len(n.cl.counter.counts))
	for key, count := range n.cl.counter.counts {
		out[key] = count
	}
	return out
}
