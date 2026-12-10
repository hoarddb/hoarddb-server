package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAnUndecidedProposalAnswersUnknownAndAGiveUpNotApplied: a proposal that may have appended says
// unknown, one that never sent its command says not_applied, and the committed-but-not-yet-applied
// wait (the one proposeOnce result that is in truth applied) is unknown too.
//
// [RED on the base: propose discards undecided and tags nothing]
func TestAnUndecidedProposalAnswersUnknownAndAGiveUpNotApplied(t *testing.T) {
	last := errors.New("no leader is elected yet")
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"gave up with nothing sent", proposalGaveUp(last, false), WriteNotApplied},
		{"gave up with an attempt undecided", proposalGaveUp(last, true), WriteUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			word, found := outcomeOf(tc.err)
			if !found || word != tc.want {
				t.Fatalf("outcome %q (tagged %v), want %q", word, found, tc.want)
			}
		})
	}

	node, _ := bpOpenWrapped(t, t.TempDir())
	t.Run("the caller's context ended after an undecided attempt", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := node.proposalEnded(ctx, cluster.CommandSetSetting, nil, last, true)
		if err == nil {
			t.Fatal("an undecided proposal whose context ended answered success")
		}
		if word, found := outcomeOf(err); !found || word != WriteUnknown {
			t.Fatalf("outcome %q (tagged %v), want unknown", word, found)
		}
	})
	t.Run("awaitApplied: committed and not yet applied here", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := node.awaitApplied(ctx, cluster.CommandSetSetting, nil, cluster.Result{StateSeq: 1 << 40})
		if err == nil {
			t.Fatal("awaitApplied returned before the state reached the command")
		}
		if word, found := outcomeOf(err); !found || word != WriteUnknown {
			t.Fatalf("outcome %q (tagged %v), want unknown", word, found)
		}
	})
	t.Run("propose with no time left changed nothing and says so", func(t *testing.T) {
		node.cl.opts.ProposalBudget = 1
		before := node.RaftLastIndex()
		_, err := node.propose(context.Background(), cluster.CommandSetSetting, nil)
		if err == nil {
			t.Fatal("propose succeeded with no budget")
		}
		if after := node.RaftLastIndex(); after != before {
			t.Fatalf("the raft log moved from %d to %d: the proposal was sent", before, after)
		}
		if word, found := outcomeOf(err); !found || word != WriteNotApplied {
			t.Fatalf("outcome %q (tagged %v), want not_applied", word, found)
		}
	})
}
