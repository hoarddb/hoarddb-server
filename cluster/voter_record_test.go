package cluster

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// voterOvertaker tries to commit another command between a SET_VOTERS stamp and its append,
// the way a relayed command or a seed report does: through Propose, from another goroutine.
// The seam waits for the attempt for wait, which is far longer than a commit takes here, so
// an attempt that can get in does.
type voterOvertaker struct {
	attempts  int
	overtook  atomic.Int64
	committed sync.WaitGroup
}

func overtakeVoterStamps(t *testing.T, r *Raft, limit int, wait time.Duration) *voterOvertaker {
	t.Helper()
	o := &voterOvertaker{}
	r.afterStamp = func(kind byte) {
		if kind != CommandSetVoters || o.attempts >= limit {
			return
		}
		o.attempts++
		landed := make(chan struct{})
		o.committed.Add(1)
		go func() {
			defer o.committed.Done()
			defer close(landed)
			state := r.State()
			_, err := r.Propose(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(state.StateSeq),
				Body: fsmCreateDatabaseBody(fmt.Sprintf("overtaker%d", len(state.Databases)+1), int64(len(state.Databases)+1), 1)})
			if err == nil {
				o.overtook.Add(1)
			}
		}()
		select {
		case <-landed:
		case <-time.After(wait):
		}
	}
	// The attempts that were held back finish, refused or not, once the record has committed.
	t.Cleanup(func() {
		r.afterStamp = nil
		o.committed.Wait()
	})
	return o
}

// promoteRecorded promotes id through leader for a test's setup and returns once the state lists
// it as a voter and leader leads again. A leadership lost between AddVoter and SET_VOTERS is the
// refusal Promote gives by design (voterLeftToNextLeader): the library already counts id as a
// voter, and the next leader's ReconcileVoters records it. The helper plays that supervisor
// (others are the cluster's other nodes), then hands the leadership back so the test goes on
// against the node it holds.
func promoteRecorded(t *testing.T, id string, leader *Raft, others ...*Raft) {
	t.Helper()
	_, err := leader.Promote(id)
	var notLeader *NotLeaderError
	if err == nil {
		return
	}
	if !errors.As(err, &notLeader) {
		t.Fatalf("promote: %v", err)
	}
	leaderAddr := hraft.ServerAddress(leader.cfg.Listener.Addr().String())
	// The hand-back depends on scheduler timing, so the window is generous; the loop returns as
	// soon as it lands.
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if leader.IsLeader() {
			// Leadership can be lost between IsLeader and ReconcileVoters on a loaded host;
			// that refusal is the transient this loop exists for, so try again.
			if _, err := leader.ReconcileVoters(); err != nil && !errors.As(err, &notLeader) {
				t.Fatalf("recording %s after the promotion lost the leadership: %v", id, err)
			}
			if slices.Contains(leader.State().Voters, id) {
				return
			}
		}
		for _, other := range others {
			if other.IsLeader() {
				// An unfinished transfer is retried by this loop.
				_ = other.raft.LeadershipTransferToServer(hraft.ServerID(leader.cfg.NodeID), leaderAddr).Error()
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("promote %s lost the leadership and %s did not get it back with the voter recorded within 60s: %v", id, leader.cfg.NodeID, err)
}

// TestSetupPromotionSurvivesLeadershipLostAfterAddVoter pins the flake of the removal test below
// (gate 3 on next 294e271f1): quickRaft's 50 ms lease is shorter than a stall of a loaded host, so
// once the second voter makes the quorum two, the leader can step down between the library's
// AddVoter and the SET_VOTERS. Promote then refuses by design (voterLeftToNextLeader) and the next
// leader records the voter. The test makes that loss certain instead of waiting for a loaded host.
func TestSetupPromotionSurvivesLeadershipLostAfterAddVoter(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	second, secondConfig := joinSecond(t, leader)
	var lost atomic.Bool
	leader.afterStamp = func(kind byte) {
		if kind != CommandSetVoters || !lost.CompareAndSwap(false, true) {
			return
		}
		transfer := leader.raft.LeadershipTransferToServer(hraft.ServerID("n2"), hraft.ServerAddress(secondConfig.Listener.Addr().String()))
		// The transfer may report a timeout when n2 is slow to win; the leader has stepped down
		// either way, which is all the test needs.
		_ = transfer.Error()
	}
	t.Cleanup(func() { leader.afterStamp = nil })
	promoteRecorded(t, "n2", leader, second)
	if voters := leader.State().Voters; !slices.Contains(voters, "n2") {
		t.Fatalf("n2 votes in the Raft group and is absent from the state's voters %v", voters)
	}
}

// TestAPromotionOvertakenMoreThanThreeTimesStillRecordsTheVoter is BUG-0900 without the disk:
// once AddVoter has committed the node votes, so the SET_VOTERS that records it must not give
// up because other commands (seed reports, on a disk where a commit costs a sync) got between
// its stamp and its append a few times.
func TestAPromotionOvertakenMoreThanThreeTimesStillRecordsTheVoter(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	joinSecond(t, leader)
	overtaker := overtakeVoterStamps(t, leader, 5, 100*time.Millisecond)
	if _, err := leader.Promote("n2"); err != nil {
		t.Fatalf("a promotion whose SET_VOTERS was overtaken %d times: %v", overtaker.overtook.Load(), err)
	}
	if voters := leader.State().Voters; !slices.Contains(voters, "n2") {
		t.Fatalf("n2 votes in the Raft group and is absent from the state's voters %v", voters)
	}
}

// TestARemovalOvertakenMoreThanThreeTimesStillRecordsTheVoterGone is the same for the removal:
// the library's RemoveServer has committed, so the state must follow.
func TestARemovalOvertakenMoreThanThreeTimesStillRecordsTheVoterGone(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	second, _ := joinSecond(t, leader)
	promoteRecorded(t, "n2", leader, second)
	overtaker := overtakeVoterStamps(t, leader, 5, 100*time.Millisecond)
	if _, err := leader.RemoveServer("n2"); err != nil {
		t.Fatalf("a removal whose SET_VOTERS was overtaken %d times: %v", overtaker.overtook.Load(), err)
	}
	if voters := leader.State().Voters; slices.Contains(voters, "n2") {
		t.Fatalf("n2 left the Raft group and is still in the state's voters %v", voters)
	}
}

// TestNoProposalGetsBetweenAVoterStampAndItsAppend is how the record is kept from losing: a
// proposal that arrives while the SET_VOTERS is stamped waits until it has committed.
// [BREAK: stamp the record with stampGate held shared]
func TestNoProposalGetsBetweenAVoterStampAndItsAppend(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	joinSecond(t, leader)
	before := leader.State().StateSeq
	overtaker := overtakeVoterStamps(t, leader, 1, 100*time.Millisecond)
	promoted, err := leader.Promote("n2")
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if got := overtaker.overtook.Load(); got != 0 {
		t.Fatalf("%d proposal committed between the stamp and the append of SET_VOTERS, want none", got)
	}
	if promoted.StateSeq != before+1 {
		t.Fatalf("SET_VOTERS committed at state_seq %d, want %d: the first stamp", promoted.StateSeq, before+1)
	}
}
