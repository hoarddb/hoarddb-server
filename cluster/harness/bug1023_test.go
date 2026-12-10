package harness_test

import (
	"context"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// bug1023Window is how long an alter is sent again; the schedule's restart-ddl step uses 30 s and
// a member that comes back on its own needs about two.
const bug1023Window = 20 * time.Second

var bug1023ConnectTo = regexp.MustCompile(`Connect to (\S+) and run it there`)

// TestAlterBucketAfterADownMemberRestartsIsAcknowledged is BUG-1023's regression test. A member
// that was committed down and is started again comes back by itself: it asks the leader to
// activate it once its pairs are ready, as a server does. Until it does, an alter whose
// declaration pair has that member as its copy is refused "confirmed by 1 of 2 copies". The
// seeded schedules ran on a cluster whose members never ask (Options.JoinerActivation off), so
// the restart-ddl step's alter could not succeed in its 30 s window: nothing but the step's
// later wait activated the member. The test runs on the options the schedules use.
func TestAlterBucketAfterADownMemberRestartsIsAcknowledged(t *testing.T) {
	const buckets = 6 // enough that some declaration pair has n3 as its copy
	c := harness.NewCluster(t, 3, scheduleClusterOptions())
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the RF=2 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	for i := range buckets {
		name := fmt.Sprintf("b%d", i)
		if err := proofRetryTransient(c, func() error {
			_, err := leader.CreateBucket(proofCtx(t), proofDB, name, wire.Field{Name: "name", Type: "string"})
			return err
		}); err != nil {
			t.Fatalf("creating bucket %s: %v", name, err)
		}
	}
	c.AwaitLeases(30 * time.Second)

	c.Kill("n3")
	c.Await("n3 committed down", 30*time.Second, func() bool {
		for _, member := range c.Node("n1").State().Members {
			if member.ID == "n3" && member.State == cluster.MemberDown {
				return true
			}
		}
		return false
	})
	c.Restart("n3")

	deadline := time.Now().Add(bug1023Window)
	for i := range buckets {
		name := fmt.Sprintf("b%d", i)
		via := "n3"
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := c.Node(via).AlterBucket(ctx, proofDB, name, wire.AlterChange{Add: []wire.FieldEntry{{Name: "extra", Type: "string"}}})
			cancel()
			if err == nil {
				break
			}
			if owner := bug1023ConnectTo.FindStringSubmatch(err.Error()); owner != nil && owner[1] != via {
				via = owner[1]
				continue
			}
			if time.Now().After(deadline) {
				t.Fatalf("alter bucket %s was not acknowledged within %s of n3 restarting from committed down: %v", name, bug1023Window, err)
			}
			// sleep-lint:allow spaces the alter retries inside bug1023Window; the answer, not the sleep, decides
			time.Sleep(250 * time.Millisecond)
		}
	}
}
