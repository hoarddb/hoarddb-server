package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// overtakeEveryVoterStamp commits a command between every SET_VOTERS stamp of r and its append,
// from inside the exclusive hold, so the record loses for as long as it tries.
func overtakeEveryVoterStamp(t *testing.T, r *Raft) {
	t.Helper()
	r.afterStamp = func(kind byte) {
		if kind != CommandSetVoters {
			return
		}
		time.Sleep(20 * time.Millisecond) // a commit on an ordinary disk; it also keeps the loop from filling the log
		state := r.State()
		next := int64(len(state.Databases) + 1)
		if _, err := r.proposeNow(context.Background(), Command{Version: CommandVersion, Kind: CommandCreateDatabase,
			BaseSeq: uint64(state.StateSeq), Body: fsmCreateDatabaseBody(fmt.Sprintf("overtaker%d", next), next, 1)}); err != nil {
			t.Errorf("the overtaking command: %v", err)
		}
	}
	t.Cleanup(func() { r.afterStamp = nil })
}

// TestAPromotionThatCannotRecordTheVoterSaysTheNodeVotes: when every stamp loses for the whole
// budget the answer must be true. The node votes, so "Nothing was changed" is false; the
// refusal says what was done, what is left, and the command that finishes it, and that command
// then does. No proposal can overtake the stamp through Propose any more, so the seam commits
// through proposeNow, inside the exclusive hold: it stands for the case that is left, a state
// that moves under the stamp because this leader's applied state trails its log.
func TestAPromotionThatCannotRecordTheVoterSaysTheNodeVotes(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	joinSecond(t, leader)
	overtakeEveryVoterStamp(t, leader)
	_, err := leader.Promote("n2")
	if !isStateMoved(err) {
		t.Fatalf("a promotion overtaken on every stamp answered %v, want a STATE_MOVED refusal (the code a caller re-runs on)", err)
	}
	if strings.Contains(err.Error(), "Nothing was changed") {
		t.Errorf("the refusal says nothing was changed although n2 already votes: %v", err)
	}
	for _, want := range []string{"n2 already votes", "'promote n2'", "'nodes'"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	if configured, confErr := leader.ConfiguredVoter("n2"); confErr != nil || !configured {
		t.Fatalf("n2 is not a voter of the Raft configuration (%v, %v): the test did not reach the half-done state", configured, confErr)
	}
	leader.afterStamp = nil
	if _, err := leader.Promote("n2"); err != nil {
		t.Fatalf("the re-run the refusal names: %v", err)
	}
	if voters := leader.State().Voters; !slices.Contains(voters, "n2") {
		t.Fatalf("after the re-run n2 is absent from the state's voters %v", voters)
	}
}

// TestARemovalThatCannotRecordTheVoterGoneSaysSo is the same for the removal, which is a step
// of replace-node: the refusal says the node no longer votes and names no statement of its own,
// because replace-node's refusal names the one to run again.
func TestARemovalThatCannotRecordTheVoterGoneSaysSo(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	joinSecond(t, leader)
	if _, err := leader.Promote("n2"); err != nil {
		t.Fatalf("promote: %v", err)
	}
	overtakeEveryVoterStamp(t, leader)
	_, err := leader.RemoveServer("n2")
	if !isStateMoved(err) {
		t.Fatalf("a removal overtaken on every stamp answered %v, want a STATE_MOVED refusal", err)
	}
	for _, unwanted := range []string{"Nothing was changed", "run '"} {
		if strings.Contains(err.Error(), unwanted) {
			t.Errorf("the refusal says %q: %v", unwanted, err)
		}
	}
	for _, want := range []string{"n2 no longer votes", "still listed as a voter", "'nodes'"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	if configured, confErr := leader.ConfiguredVoter("n2"); confErr != nil || configured {
		t.Fatalf("n2 is still a voter of the Raft configuration (%v, %v): the test did not reach the half-done state", configured, confErr)
	}
}

// TestAPromotionWhoseLeaderStepsDownAfterAddVoterSaysTheNodeVotes: the other way a promotion
// stops between the library's AddVoter and its SET_VOTERS is a leader that loses the
// leadership there (here its Raft stops, which is a lost leadership the test controls). The node votes by then, so "it cannot change the cluster" is false: the
// answer keeps the not-leader error a relay acts on and says what was done and that the new
// leader records the rest (ReconcileVoters on its supervisor steps).
// [BREAK: return recordVoter's not-leader error unchanged]
func TestAPromotionWhoseLeaderStepsDownAfterAddVoterSaysTheNodeVotes(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	joinSecond(t, leader)
	HoldPromotionsForTest(func(string) {
		// Shutting the library down is a leadership lost for certain; a transfer can time out
		// on a loaded host and leave n1 leading (seen under -race on a test VM).
		if err := leader.raft.Shutdown().Error(); err != nil {
			t.Errorf("stopping n1's Raft: %v", err)
		}
	})
	t.Cleanup(func() { HoldPromotionsForTest(nil) })
	_, err := leader.Promote("n2")
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("a promotion whose leader stepped down after AddVoter answered %v, want the not-leader error", err)
	}
	if strings.Contains(err.Error(), "cannot change the cluster") {
		t.Errorf("the answer says the cluster could not be changed although n2 already votes: %v", err)
	}
	for _, want := range []string{"n2 already votes", "'nodes'"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the answer does not say %q: %v", want, err)
		}
	}
}
