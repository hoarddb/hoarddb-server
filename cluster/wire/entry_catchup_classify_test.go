package wire

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestReadIndexFailureIsJudgedByWhatTheReadIndexReturned (BUG-1186 D2 review F4): the catch-up words a
// failed read index by the failure itself. The NO_QUORUM the read index gives before any round, because
// the node saw no voter majority, stays NO_QUORUM even when the majority is back by the time the
// catch-up looks: it was refused after no wait, so "no answer in 2s" would be false.
// [BREAK F4: the failure judged by reading the node's quorum again]
func TestReadIndexFailureIsJudgedByWhatTheReadIndexReturned(t *testing.T) {
	noQuorum := func(cause error) error {
		return errors.Join(&cluster.Error{Code: cluster.CodeNoQuorum, Message: "no majority"}, cause)
	}
	for name, tc := range map[string]struct {
		failure               error
		callerEnded, stopping bool
		want                  readIndexFailure
	}{
		"refused before any round, majority back since": {noQuorum(errNoVoterMajority), false, false, readIndexAsIs},
		"refused before any round on a stopping node":   {noQuorum(errNoVoterMajority), false, true, readIndexAsIs},
		"rounds asked, none answered":                   {noQuorum(errors.New("deadline exceeded")), false, false, readIndexSlow},
		"the caller gave up":                            {noQuorum(errors.New("canceled")), true, false, readIndexAsIs},
		"the node is stopping":                          {noQuorum(errReadIndexClosed), false, true, readIndexStopping},
	} {
		if got := classifyReadIndexFailure(tc.failure, tc.callerEnded, tc.stopping); got != tc.want {
			t.Errorf("%s: classified %d, want %d", name, got, tc.want)
		}
	}
}
