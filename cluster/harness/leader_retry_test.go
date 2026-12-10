package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestProposeAsLeaderAsksWhoLeadsWhenTheNodeItHeldIsCutOff: BUG-1103. The five-voter rows send
// a cluster command through the leader they found once. When that node is cut off from the rest
// it is no longer the leader and cannot relay, so it answers "no leader is elected yet" and the
// command never reaches the three survivors that still form a quorum. The retry asks which node
// leads now and sends through that one.
func TestProposeAsLeaderAsksWhoLeadsWhenTheNodeItHeldIsCutOff(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{ProposalBudget: 2 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cutOff := ""
	err := c.ProposeAsLeader(quorumFailoverBudget, func(_ context.Context, leader *wire.Node) error {
		if cutOff == "" {
			// The node this attempt was handed stops being the leader the rest can reach; the
			// other four voters elect another, and only they can commit the command.
			cutOff = leader.Identity().ID
			c.Pause(cutOff)
		}
		return errCreateRF(ctx, leader)
	})
	if err != nil {
		t.Fatalf("a cluster command through the current leader after %s was cut off failed: %v", cutOff, err)
	}
	if cutOff == "" {
		t.Fatal("the retry was never handed a leader to cut off")
	}
	if state := c.Node(c.AwaitLeader(10 * time.Second)).State(); len(state.Databases) == 0 {
		t.Fatal("the command was answered without the database it creates in the committed state")
	}
}

// errCreateRF creates the RF 3 database the five-voter rows use, through leader.
func errCreateRF(ctx context.Context, leader *wire.Node) error {
	_, err := leader.CreateDatabaseRF(ctx, proofDB, 3)
	return err
}
