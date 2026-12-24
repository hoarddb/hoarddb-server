package cluster

import (
	"errors"
	"fmt"
	"slices"
	"time"

	hraft "github.com/hashicorp/raft"
)

// handOverElections is the budget of a handover in election timeouts. An election the others
// run by timeout costs them a heartbeat timeout and an election, two to four election timeouts
// when it goes well, so a handover that took longer would cost more than the election it saves.
const handOverElections = 4

// HandOver gives Raft leadership to another voter: before this node stops, so the nodes that stay
// do not wait out a heartbeat timeout and an election with no lease (BUG-0998), and when its state
// machine has stopped covering what the cluster committed (BUG-1200), so another voter can grant
// leases. It is a no-op, with an empty successor, on a node that does not lead, has no other voter
// or cannot reach a majority (nobody could be elected).
//
// Every wait on the library is bounded and ends at Close: the library answers its futures from its
// main loop, which a full FSM queue blocks, and can leave a future unanswered at shutdown
// (BUG-1172). So HandOver returns within its budget whatever the library does.
//
// It tries the voters the committed state does not hold down first, one at a time, until one
// takes over or four election timeouts have passed. A voter is asked only after it answered a
// new connection just now: the library cannot abort a transfer to a voter that has stopped
// answering, and refuses every other transfer while that one waits. After each transfer it waits
// to know the new leader: in a ring of two voters the successor needs this node's vote, so
// shutting Raft down the moment leadership is lost could leave no leader at all.
//
// An error means nobody took over; the caller stops anyway and the others elect by timeout.
// Nothing is committed and no epoch changes, so no lease rule is touched: a grant needs a
// quorum round in the grantor's own term, which the old leader cannot pass once a majority has
// elected the successor.
func (r *Raft) HandOver() (successor string, err error) {
	if r.raft == nil || !r.IsLeader() {
		return "", nil
	}
	election := r.electionTimeout()
	var conf hraft.Configuration
	if err := r.awaitLibrary(election, func() error {
		var confErr error
		conf, confErr = r.configuration()
		return confErr
	}); err != nil {
		return "", fmt.Errorf("handing leadership over: %w", err)
	}
	targets := handOverOrder(conf, r.State(), r.cfg.NodeID)
	if len(targets) == 0 {
		return "", nil
	}
	if err := r.awaitLibrary(election, func() error { _, err := r.VerifyLeader(); return err }); err != nil {
		// This node cannot reach a majority, so no other voter can be elected either: the last
		// node of a ring that is being stopped whole is here. There is nobody to hand to.
		return "", nil
	}
	return r.handOverTo(targets, handOverSteps{
		answers: func(target hraft.Server, within time.Duration) error {
			return r.stream.answers(target.Address, within)
		},
		transfer: func(target hraft.Server) error {
			// The library's own transfer gives up after one election timeout; twice that is its
			// answer's bound here.
			return r.awaitLibrary(2*election, func() error {
				return r.raft.LeadershipTransferToServer(target.ID, target.Address).Error()
			})
		},
		release: func(target hraft.Server) { r.stream.dropDialed(target.Address) },
	})
}

// TransferLeadershipForTest asks the library to hand leadership to voter id and waits for its
// verdict. A test moves leadership to the node it means to hold with it; a server never calls it
// (a stop uses HandOver). The library can answer an error after the transfer worked (BUG-0820), so
// the caller judges by who leads, not by the error.
func (r *Raft) TransferLeadershipForTest(id string) error {
	conf, err := r.configuration()
	if err != nil {
		return fmt.Errorf("moving leadership to %s: %w", id, err)
	}
	for _, server := range conf.Servers {
		if string(server.ID) == id {
			if err := r.raft.LeadershipTransferToServer(server.ID, server.Address).Error(); err != nil {
				return fmt.Errorf("moving leadership to %s: %w", id, err)
			}
			return nil
		}
	}
	return fmt.Errorf("moving leadership to %s: it is not in the Raft configuration", id)
}

// awaitLibrary runs call, a wait on a library future, on a goroutine of its own and returns its
// answer, or an error once within has passed or Close has started. The goroutine may stay parked
// on a future the library never answers; it holds nothing but the future, and the buffered channel
// lets it exit if answered.
func (r *Raft) awaitLibrary(within time.Duration, call func() error) error {
	answered := make(chan error, 1)
	go func() { answered <- call() }()
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case err := <-answered:
		return err
	case <-timer.C:
		return fmt.Errorf("%s: the Raft library did not answer within %s", r.cfg.NodeID, within)
	case <-r.closing:
		return fmt.Errorf("%s is closing", r.cfg.NodeID)
	}
}

// handOverSteps are the three things a handover does to a voter. They are a struct so a test
// can stand in for the library, whose refusals depend on timing.
type handOverSteps struct {
	// answers reports whether the voter completes a new connection within the bound.
	answers func(target hraft.Server, within time.Duration) error
	// transfer asks the library to hand leadership to the voter and waits for its verdict.
	transfer func(target hraft.Server) error
	// release ends whatever the library still has in flight to the voter after a transfer
	// that did not succeed, so the library accepts the next transfer.
	release func(target hraft.Server)
}

// handOverTo tries the targets in order inside the handover's budget and returns the leader
// that took over.
func (r *Raft) handOverTo(targets []hraft.Server, steps handOverSteps) (successor string, err error) {
	election := r.electionTimeout()
	budget := handOverElections * election
	deadline := time.Now().Add(budget)
	var refusals []error
	for _, target := range targets {
		if !time.Now().Before(deadline) {
			break
		}
		if err := steps.answers(target, min(election, time.Until(deadline))); err != nil {
			refusals = append(refusals, fmt.Errorf("to %s: it did not answer a new connection, so it was not asked: %w", target.ID, err))
			continue
		}
		attempt := time.Now()
		transferErr := r.transferOnce(target, steps, deadline)
		if errors.Is(transferErr, hraft.ErrNotLeader) {
			// Leadership moved by itself meanwhile: there is nothing left to hand over.
			return r.awaitOtherLeader(deadline), nil
		}
		if transferErr != nil && time.Since(attempt) < election {
			// Refused at once: the target could not be brought up to date or told to start. An
			// attempt that ran into the library's own timeout, one election timeout, is
			// different: the target may have been told to start its election and may win it a
			// moment later, so that one is waited for like a transfer that returned in time.
			steps.release(target)
			refusals = append(refusals, fmt.Errorf("to %s: %w", target.ID, transferErr))
			continue
		}
		// One more election timeout for the target's election, not the rest of the budget: a
		// target that stopped answering after it was asked must leave time for the next one.
		if leader := r.awaitOtherLeader(earlier(deadline, time.Now().Add(election))); leader != "" {
			return leader, nil
		}
		steps.release(target)
		refusals = append(refusals, fmt.Errorf("to %s: it was told to take over and no leader was known %s later", target.ID, time.Since(attempt).Round(time.Millisecond)))
	}
	return "", fmt.Errorf("handing leadership over to one of %d other voters within %s: %w", len(targets), budget, errors.Join(refusals...))
}

// transferRetryPause is how long a transfer the library would not take yet waits before it
// is offered again.
const transferRetryPause = 5 * time.Millisecond

// transferOnce asks the library for one transfer to target. The library takes one transfer at a
// time and none while the last one is still being cleared away: a refusal that says so is not
// the target's, so the transfer is offered again, once for a full queue and until the deadline
// while an earlier transfer is still in flight (a second transfer is never started beside it).
func (r *Raft) transferOnce(target hraft.Server, steps handOverSteps, deadline time.Time) error {
	transferErr := steps.transfer(target)
	if errors.Is(transferErr, hraft.ErrEnqueueTimeout) {
		time.Sleep(transferRetryPause)
		transferErr = steps.transfer(target)
	}
	for errors.Is(transferErr, hraft.ErrLeadershipTransferInProgress) && time.Now().Before(deadline) {
		time.Sleep(transferRetryPause)
		transferErr = steps.transfer(target)
	}
	return transferErr
}

// handOverOrder is the configuration's voters other than self, those the committed state does
// not hold down, dead or removed first: one that is gone costs the handover the time it takes
// to find that out.
func handOverOrder(conf hraft.Configuration, state ClusterState, self string) []hraft.Server {
	var targets []hraft.Server
	for _, server := range conf.Servers {
		if server.Suffrage == hraft.Voter && string(server.ID) != self {
			targets = append(targets, server)
		}
	}
	gone := func(server hraft.Server) bool {
		i, member := state.memberIndex(string(server.ID))
		return !member || state.Members[i].State == MemberDown || state.Members[i].State == MemberDead || state.Members[i].State == MemberRemoved
	}
	slices.SortStableFunc(targets, func(a, b hraft.Server) int {
		switch goneA, goneB := gone(a), gone(b); {
		case goneA == goneB:
			return 0
		case goneB:
			return -1
		}
		return 1
	})
	return targets
}

// electionTimeout is the election timeout this node's Raft runs with.
func (r *Raft) electionTimeout() time.Duration {
	if r.cfg.ElectionTimeout > 0 {
		return r.cfg.ElectionTimeout
	}
	return hraft.DefaultConfig().ElectionTimeout
}

// awaitOtherLeader waits until this node knows a leader other than itself, or until deadline,
// and returns that leader's id, empty when none was known in time.
func (r *Raft) awaitOtherLeader(deadline time.Time) string {
	for {
		if leader := r.Leader(); leader != "" && leader != r.cfg.NodeID {
			return leader
		}
		if !time.Now().Before(deadline) {
			return ""
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// earlier is the earlier of two instants.
func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
