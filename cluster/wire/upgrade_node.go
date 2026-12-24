package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/version"
)

// This file is the node end of 'status upgrade' and 'finalize to <n>' (readiness, the relay's re-check and the refusal mapping):
// the readiness asks over the identity channel, which cluster.PlanFinalize and
// cluster.BuildUpgradeReport judge, the proposal of SET_CLUSTER_VERSION, and the leader's second
// check of a relayed finalize.

const (
	// readinessAskTimeout bounds one member's answer to the node a finalize or a status was run on.
	readinessAskTimeout = 2 * time.Second
	// readinessRecheckTimeout bounds one member's answer to the leader that checks a relayed
	// finalize again, so the entry node's check, the leader's and the commit fit inside
	// relayCallTimeout.
	readinessRecheckTimeout = time.Second
	// readinessCauseBytes bounds the cause of a member that did not answer, so a row's reason fits
	// its 255 bytes.
	readinessCauseBytes = 160
)

// ReadinessAsk asks one member what it can run. The default asks over the identity channel; a test
// replaces it on one node to make that node's own check wrong, so the leader's re-check of a
// relayed finalize is the only thing that can stop the entry.
type ReadinessAsk func(ctx context.Context, member cluster.Member) cluster.MemberReadiness

// SetReadinessAsk replaces how this node asks members what they can run (the seam a test uses to make a node's answer wrong). A nil ask
// restores the identity channel.
func (n *Node) SetReadinessAsk(ask ReadinessAsk) {
	if ask == nil {
		n.readinessAsk.Store(nil)
		return
	}
	n.readinessAsk.Store(&ask)
}

// askMemberReadiness is the default ReadinessAsk: an identity request to the member, which judges
// no range (the joining flag stays off: a member held below its Min must still answer).
func (n *Node) askMemberReadiness(ctx context.Context, member cluster.Member) cluster.MemberReadiness {
	identity, err := n.askIdentity(ctx, member.ID, member.DataAddr, identityAsk{registered: true})
	if err != nil {
		return cluster.MemberReadiness{ID: member.ID, Cause: readinessCause(err)}
	}
	return cluster.MemberReadiness{ID: member.ID, Answered: true, Build: identity.Build, Range: identity.Range}
}

// readinessCause is the few words that say why a member did not answer: the cause of an
// unreachable identity ask, else the first sentence of the refusal, on one line.
func readinessCause(err error) string {
	text := err.Error()
	var unreachable *unreachableError
	if errors.As(err, &unreachable) {
		text = unreachable.cause.Error()
	} else if sentence, _, found := strings.Cut(text, ". "); found {
		text = sentence
	}
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text)
	if len(text) > readinessCauseBytes {
		text = strings.ToValidUTF8(text[:readinessCauseBytes], "")
	}
	return text
}

// askReadiness asks every member of state that is not removed what it can run, in parallel, limit
// each. This node answers for itself, locally, from its own range and build: it never asks itself
// over the channel.
func (n *Node) askReadiness(ctx context.Context, state cluster.ClusterState, limit time.Duration) []cluster.MemberReadiness {
	ask := n.askMemberReadiness
	if custom := n.readinessAsk.Load(); custom != nil {
		ask = *custom
	}
	var members []cluster.Member
	for _, member := range state.Members {
		if member.State != cluster.MemberRemoved {
			members = append(members, member)
		}
	}
	answers := make([]cluster.MemberReadiness, len(members))
	var asking sync.WaitGroup
	for i, member := range members {
		if member.ID == n.cfg.NodeID {
			answers[i] = cluster.MemberReadiness{ID: member.ID, Answered: true, Build: version.Version, Range: n.stateRange()}
			continue
		}
		asking.Add(1)
		go func() {
			defer asking.Done()
			askCtx, cancel := context.WithTimeout(ctx, limit)
			defer cancel()
			answers[i] = ask(askCtx, member)
			// A member that answers slower than this ask's limit is not down: say the limit, so a
			// loaded cluster's operator knows to try again and not to look for a dead node.
			if !answers[i].Answered && errors.Is(askCtx.Err(), context.DeadlineExceeded) {
				answers[i].Cause = fmt.Sprintf("no answer within %s", limit)
			}
		}()
	}
	asking.Wait()
	return answers
}

// UpgradeStatus asks every member what it can run, now, and reports it against the committed
// cluster version. It runs on any member.
func (n *Node) UpgradeStatus(ctx context.Context) (cluster.UpgradeReport, error) {
	if n.cl == nil {
		return cluster.UpgradeReport{}, ErrUpgradeDisabled
	}
	state := n.raft.State()
	return cluster.BuildUpgradeReport(state, n.askReadiness(ctx, state, readinessAskTimeout)), nil
}

// Finalize moves the cluster version to to once every member can run it. It runs on any member: a
// follower relays the proposal to the leader, which asks every member again before it appends.
func (n *Node) Finalize(ctx context.Context, to uint8) (MembershipOutcome, error) {
	if n.cl == nil {
		return MembershipOutcome{}, ErrUpgradeDisabled
	}
	state := n.raft.State()
	plan, err := cluster.PlanFinalize(state, n.askReadiness(ctx, state, readinessAskTimeout), to)
	if err != nil {
		return MembershipOutcome{}, err
	}
	result, undecided, err := n.proposeTracked(ctx, cluster.CommandSetClusterVersion, cluster.SetClusterVersionBody(plan.From, plan.To, plan.Members))
	if err != nil {
		return MembershipOutcome{}, n.finalizeFailure(err, undecided, plan.From, plan.To)
	}
	return MembershipOutcome{Epoch: result.Epoch, StateSeq: result.StateSeq, Result: finalizeResult(plan.To)}, nil
}

// finalizeResult is the result line of a committed finalize.
func finalizeResult(to uint8) string {
	return fmt.Sprintf("the cluster now runs version %d. Features of version %d are on, and a member on a build that cannot run it is refused by every other member.", to, to)
}

// finalizeFailure words the error of a finalize that did not commit: the state machine's refusals
// as the operator's texts (a refusal the leader already worded passes through), and an outcome
// that is not known as the unknown-outcome text.
func (n *Node) finalizeFailure(err error, undecided bool, from, to uint8) error {
	attempt := cluster.FinalizeAttempt{From: from, To: to, Current: n.raft.ClusterVersion(), Self: n.cfg.NodeID, SelfBuild: version.Version}
	mapped := cluster.MapFinalizeRefusal(err, attempt)
	var refusal *cluster.Error
	if errors.As(mapped, &refusal) {
		switch refusal.Code {
		case cluster.CodeConflict, cluster.CodeClusterMismatch, cluster.CodeInvalidArgument, cluster.CodePermissionDenied:
			return mapped
		}
	}
	if undecided {
		return cluster.FinalizeUndecided(from, to)
	}
	return mapped
}

// finalizeTarget reads the from and to of a SET_CLUSTER_VERSION body.
func finalizeTarget(body []byte) (from, to uint8, ok bool) {
	doc := bsoncore.Document(body)
	fromValue, okFrom := doc.Lookup("from").Int32OK()
	toValue, okTo := doc.Lookup("to").Int32OK()
	if !okFrom || !okTo || fromValue < 0 || fromValue > maxClusterVersion || toValue < 0 || toValue > maxClusterVersion {
		return 0, 0, false
	}
	return uint8(fromValue), uint8(toValue), true
}

// relayFinalizeAuthority is the leader's check of a relayed finalize: the target is above the
// committed version (before any ask), every member answers again for itself (the entry node's own
// check may be wrong, and a member upgraded or stopped since), and the state machine's dry run
// accepts the command, its refusals worded for the operator. Any committed member may relay one.
func (n *Node) relayFinalizeAuthority(ctx context.Context, req []byte) error {
	from, to, ok := finalizeTarget(req)
	state := n.raft.State()
	if ok {
		if to <= state.ClusterVersion {
			return cluster.MapFinalizeRefusal(&cluster.Error{Code: cluster.CodeConflict, Message: fmt.Sprintf("the cluster runs version %d, not %d", state.ClusterVersion, from)},
				cluster.FinalizeAttempt{From: from, To: to, Current: state.ClusterVersion})
		}
		if _, err := cluster.PlanFinalize(state, n.askReadiness(ctx, state, readinessRecheckTimeout), to); err != nil {
			return err
		}
	}
	err := n.raft.DryRun(ctx, cluster.Command{Version: cluster.CommandVersion, Kind: cluster.CommandSetClusterVersion, BaseSeq: uint64(n.raft.StateSeq()), Body: req})
	if err == nil {
		return nil
	}
	return cluster.MapFinalizeRefusal(err, cluster.FinalizeAttempt{From: from, To: to, Current: n.raft.ClusterVersion(), Self: n.cfg.NodeID, SelfBuild: version.Version})
}
