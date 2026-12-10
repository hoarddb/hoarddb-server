package cluster

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	hraft "github.com/hashicorp/raft"
)

// ReconcileVoters makes the state's voter list match the Raft configuration, the real source of
// quorum. Promote and RemoveServer commit the configuration change first and propose SET_VOTERS
// second, so a leader that dies or loses leadership between the two leaves the state behind; the
// new leader calls this on each supervisor step and proposes SET_VOTERS for every difference. It
// does nothing on a node that is not the leader, and returns how many commands it proposed.
//
// It also removes an orphan nonvoter: a configured nonvoter with no member row and no join running
// on this leader (the leader that was adding it died before REGISTER_MEMBER committed). A witness
// is a nonvoter in the configuration but has its row, so it is not one.
//
// A witness is exempt: it joins as a Raft non-voter and is granted its vote by SET_VOTERS alone
// (membership-and-failure section 87), so it is a state voter by design and is never removed.
//
// A configured voter with no committed member row (a join whose REGISTER_MEMBER was refused after
// the library added it) cannot be recorded, because SET_VOTERS needs the row. It is returned as an
// error naming the node, once per node and process, so the operator hears of it and the
// supervisor does not repeat it every heartbeat. Lock order: voterMu is taken before anything
// else the node locks, and no proposal serializer is held inside it.
func (r *Raft) ReconcileVoters() (int, error) {
	if !r.IsLeader() || r.IsDiverged() {
		return 0, nil // a flagged leader changes no raft configuration
	}
	if !r.voterMu.TryLock() {
		return 0, nil // a promotion or removal is mid-way; the next step sees its result
	}
	defer r.voterMu.Unlock()
	conf, err := r.configuration()
	if err != nil {
		return 0, err
	}
	configured := make([]string, 0, len(conf.Servers))
	for _, server := range conf.Servers {
		if server.Suffrage == hraft.Voter {
			configured = append(configured, string(server.ID))
		}
	}
	state := r.State()
	if r.hasUnrecordedServer(conf, state) {
		// A leader that has just been elected may not have applied the entries of the leaders
		// before it, so a row can be committed and not yet in this state. Judging a server by
		// that state would remove a joiner whose row is on its way: wait for the log to be applied
		// first, and look again.
		if !r.barrierWithin(reconcileBarrier) {
			return 0, nil // not settled yet; the next step looks again
		}
		state = r.State()
	}
	changed := 0
	var orphaned []string
	// This leader first: every SET_VOTERS below carries its signature, and a signature counts
	// only from a committed voter. A leader the committed voters do not list yet records itself
	// with another voter's signature (recordOwnVote), and waits for one if none answers.
	if self := r.cfg.NodeID; slices.Contains(configured, self) && !slices.Contains(state.Voters, self) {
		if _, member := state.memberIndex(self); member {
			recorded, err := r.recordOwnVote(state)
			if err != nil || !recorded {
				return changed, err
			}
			changed++
			state = r.State()
		}
	}
	for _, server := range conf.Servers {
		if server.Suffrage == hraft.Voter {
			continue
		}
		// An orphan nonvoter: the library holds the server, no member row names it, and no join
		// is running here. A leader that died between AddNonvoter and REGISTER_MEMBER left it. It
		// does not count in quorum, so removing it costs nothing.
		if _, member := state.memberIndex(string(server.ID)); member {
			continue
		}
		removed, err := r.removeOrphan(string(server.ID))
		if err != nil {
			return changed, err
		}
		if removed {
			changed++
		}
	}
	for _, id := range configured {
		_, member := state.memberIndex(id)
		if !member {
			if !r.orphans[id] {
				if r.orphans == nil {
					r.orphans = map[string]bool{}
				}
				r.orphans[id] = true
				orphaned = append(orphaned, id)
			}
			continue
		}
		if slices.Contains(state.Voters, id) {
			continue
		}
		if _, err := r.proposeVoter(id, true); err != nil {
			return changed, fmt.Errorf("record %s as a voter: %w", id, err)
		}
		changed++
	}
	for _, id := range state.Voters {
		if slices.Contains(configured, id) {
			continue
		}
		if i, member := state.memberIndex(id); member && state.Members[i].Witness {
			continue
		}
		if _, err := r.proposeVoter(id, false); err != nil {
			return changed, fmt.Errorf("record %s as no longer a voter: %w", id, err)
		}
		changed++
	}
	if len(orphaned) > 0 {
		return changed, fmt.Errorf("%s is a voter in the Raft configuration but has no member row, so the cluster state cannot record it: "+
			"run 'remove_node %s' to drop it, or join it again", strings.Join(orphaned, ", "), orphaned[0])
	}
	return changed, nil
}

// removeOrphan removes a nonvoter no member row names, and does it atomically against AddJoiner's
// mark: the check and the library's RemoveServer both run under joinsMu, and AddJoiner takes the
// same lock before it marks, so a join either marked first (the sweep sees the mark and leaves
// the server) or waits until the removal has committed and then adds the server again. The row is
// read afresh under the lock because a join may have registered since the caller read its state.
// Lock order: voterMu (held by the sweep), then joinsMu; nothing takes them the other way round,
// and the library's RemoveServer calls back into neither. It reports whether it removed the server.
func (r *Raft) removeOrphan(id string) (bool, error) {
	if r.beforeOrphanCheck != nil {
		r.beforeOrphanCheck(id)
	}
	r.joinsMu.Lock()
	defer r.joinsMu.Unlock()
	fresh := r.State()
	if _, member := fresh.memberIndex(id); member {
		return false, nil
	}
	if _, running := r.joins[id]; running {
		return false, nil
	}
	if r.afterOrphanCheck != nil {
		r.afterOrphanCheck(id)
	}
	if err := r.raft.RemoveServer(hraft.ServerID(id), 0, raftApplyTimeout).Error(); err != nil {
		return false, fmt.Errorf("remove %s, a nonvoter no member row names: %w", id, err)
	}
	return true, nil
}

// reconcileBarrier bounds the wait for the log to be applied before a server is judged to have no
// row. It is short because the supervisor that calls it also renews leases: a wait here delays
// every grant, so the bound is a fraction of the lease and the sweep simply looks again next step.
const reconcileBarrier = 250 * time.Millisecond

// barrierWithin waits at most d for the FSM to apply every command the log holds now, and reports
// whether it did: what awaitFSMCaughtUp waits for, bounded by d. It polls instead of waiting on a
// library barrier because a barrier future the FSM goroutine still holds when the node shuts down
// is never resolved, and a goroutine waiting on it outlived Close (a -race run of the package, with
// the sweep's bounded-wait test holding the FSM).
func (r *Raft) barrierWithin(d time.Duration) bool {
	last, err := lastCommandIndex(r.store)
	if err != nil {
		return false
	}
	deadline := time.Now().Add(d)
	for r.appliedFloor() < last {
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

// SettledWithin waits at most d for this node to apply every command its log holds, and reports
// whether it did. A leader reads the state it decides a membership change on only after this: a
// new leader may not have applied the tail of its predecessor's log yet.
func (r *Raft) SettledWithin(d time.Duration) bool { return r.barrierWithin(d) }

// hasUnrecordedServer reports whether a server of the configuration has no member row in state and
// no join running here, and is not a voter already reported as an orphan: that one is known and
// stays unrecorded until an operator acts, so waiting for the log on its account every step would
// put a barrier in the lease path for good.
func (r *Raft) hasUnrecordedServer(conf hraft.Configuration, state ClusterState) bool {
	for _, server := range conf.Servers {
		id := string(server.ID)
		if _, member := state.memberIndex(id); member || r.joinInFlight(id) {
			continue
		}
		if server.Suffrage == hraft.Voter && r.orphans[id] {
			continue
		}
		return true
	}
	return false
}

// voteSignTimeout bounds one ask of a voter for its signature on this leader's own vote.
const voteSignTimeout = 2 * time.Second

// recordOwnVote commits SET_VOTERS for this leader itself, signed by a voter already in force:
// no node signs its own vote, so every committed ledger stays pushable.
// It asks the committed voters in turn and commits with the first signature that verifies. When none
// answers it records nothing and returns false with no error: the supervisor's next step asks
// again, and until then this leader proposes no other SET_VOTERS, which it could not sign either.
func (r *Raft) recordOwnVote(state ClusterState) (bool, error) {
	if r.cfg.AskVoteSignature == nil {
		return false, fmt.Errorf("leader %s is a voter of the Raft configuration and not of the committed voters, and it has no way to ask another voter to sign its vote", r.cfg.NodeID)
	}
	for _, voter := range state.Voters {
		if voter == r.cfg.NodeID {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), voteSignTimeout)
		sig, err := r.cfg.AskVoteSignature(ctx, voter, len(state.Ledger))
		cancel()
		if err != nil {
			r.cfg.Logger.Debug("a voter did not sign this leader's own vote", "voter", voter, "error", err)
			continue
		}
		// Checked here, not left to the proposal's dry run: a refused proposal would end the loop, and
		// one voter answering a bad signature first would keep this vote unrecorded for good.
		vote := LedgerEntry{Kind: LedgerVoter, ID: r.cfg.NodeID, Voting: true, Signatures: []LedgerSignature{sig}}
		if err := verifyLedgerEntry(state.ClusterID, len(state.Ledger), vote, state.Voters, state.MemberKey); err != nil {
			r.cfg.Logger.Warn("a voter's signature on this leader's own vote does not verify; asking the next voter", "voter", voter, "error", err)
			continue
		}
		_, err = r.Propose(Command{Version: CommandVersion, Kind: CommandSetVoters, BaseSeq: uint64(state.StateSeq),
			Body: SetVotersBody(r.cfg.NodeID, true, []LedgerSignature{sig})})
		if isStateMoved(err) {
			return false, nil // the next step signs again at the new position
		}
		if err != nil {
			return false, fmt.Errorf("record %s as a voter with %s's signature: %w", r.cfg.NodeID, voter, err)
		}
		return true, nil
	}
	r.cfg.Logger.Warn("no committed voter signed this leader's own vote yet; it asks again at the next step", "leader", r.cfg.NodeID, "voters", state.Voters)
	return false, nil
}

// SignVoteFor is a committed voter's signature on the ledger entry that records asker's own vote,
// at ledger position position: what Raft.recordOwnVote on asker asks for. It signs only a vote this
// node can see is a fact: asker is a voter of this node's Raft configuration and a committed
// member, it is the leader this node follows, this node is a committed voter, and position is the
// length of the ledger it has applied (a node behind or ahead refuses, and the asker asks again or
// asks another voter).
func (r *Raft) SignVoteFor(asker string, position int) (LedgerSignature, error) {
	state := r.State()
	if !slices.Contains(state.Voters, r.cfg.NodeID) {
		return LedgerSignature{}, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("node %s is not a committed voter, so its signature on %s's vote would count for nothing", r.cfg.NodeID, asker)}
	}
	if _, member := state.memberIndex(asker); !member {
		return LedgerSignature{}, &Error{Code: CodeNotFound, Message: fmt.Sprintf("node %s holds no member row for %s, so it signs no vote for it", r.cfg.NodeID, asker)}
	}
	// Only a leader records its own vote (recordOwnVote), so only the leader this node follows is
	// signed for: a voter of the uncommitted configuration that does not lead would otherwise get a
	// signature it could use in a forged ledger (security pass 3, S3-2).
	if leader := r.Leader(); leader != asker {
		return LedgerSignature{}, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("node %s follows leader %q, and only the leader asks for its own vote, so it signs no vote for %s; ask again once %s leads", r.cfg.NodeID, leader, asker, asker)}
	}
	if position != len(state.Ledger) {
		return LedgerSignature{}, &Error{Code: CodeStateMoved, Message: fmt.Sprintf("node %s has applied %d ledger entries and was asked to sign at position %d; ask again", r.cfg.NodeID, len(state.Ledger), position)}
	}
	conf, err := r.configuration()
	if err != nil {
		return LedgerSignature{}, err
	}
	if !slices.ContainsFunc(conf.Servers, func(s hraft.Server) bool { return string(s.ID) == asker && s.Suffrage == hraft.Voter }) {
		return LedgerSignature{}, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("node %s's Raft configuration does not make %s a voter, so it signs no vote for it", r.cfg.NodeID, asker)}
	}
	e := LedgerEntry{Kind: LedgerVoter, ID: asker, Voting: true}
	return SignLedgerEntry(r.cfg.NodeKey, r.cfg.NodeID, state.ClusterID, position, e), nil
}
