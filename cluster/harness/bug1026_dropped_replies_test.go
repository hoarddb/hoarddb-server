package harness_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1026Bound is the ledger's default bound on how long a running member may refuse every
// request through it (invariant I5, refusals-are-named).
const bug1026Bound = 3 * time.Second

// bug1026Served sends one upsert or one read of id through via until it is served, and fails the
// row when that takes longer than budget. A lease round that runs late on a loaded host refuses
// a request or two on a healthy cluster, so one refusal is not a failure; a member that refuses
// the pair for the whole budget is.
func bug1026Served(t *testing.T, l *harness.Ledger, c *harness.Cluster, via, id string, write bool, budget time.Duration) {
	t.Helper()
	verb := "read"
	if write {
		verb = "write"
	}
	c.Await(fmt.Sprintf("a %s of %s through %s to be served", verb, id, via), budget, func() bool {
		err := bug1026Send(l, c, via, id, write)
		if err != nil {
			t.Logf("%s of %s through %s was refused: %v", verb, id, via, err)
		}
		return err == nil
	})
}

// bug1026Send is one upsert or one read through the ledger. A read answered NOT_FOUND was served.
func bug1026Send(l *harness.Ledger, c *harness.Cluster, via, id string, write bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if write {
		_, err := l.Upsert(ctx, c, via, "w-"+via, id)
		return err
	}
	_, err := l.Read(ctx, c, via, "r-"+via, id)
	var coded *cluster.Error
	if errors.As(err, &coded) && coded.Code == cluster.CodeNotFound {
		return nil
	}
	return err
}

// TestAMemberKeepsServingWhileAPeersDataRepliesAreDropped is the narrow row BUG-1026 asks for: it
// holds the fault the bug names, drop-replies from->to on the data channel, for longer than the
// ledger's 3 s bound and sends requests through all three members the whole time.
//
// The fault makes from lose the data-channel answers of to, so the only requests that cannot be
// answered are the ones from forwards to a pair to owns (the request is applied there and the
// answer is lost, which from reports as UNAVAILABLE with an unknown outcome). Everything else
// must be served: every pair through to and through the third member, and through from the pairs
// from and the third member own. Then the ledger judges the run, refusals-are-named included.
//
// Every member has served the bucket before the fault begins, so each holds its declaration. A
// member that has never read the declaration is another case and is not this row: it must fetch
// it from the member that stores it, on the data channel, and while that member's answers are
// dropped it refuses the whole bucket DECL_UNAVAILABLE (recorded in the bug file).
//
// The row was green when it was added, with no product change: the bug's one sighting (seed
// 333945532, "refused 51 requests in a row") is BUG-0998, a stopping leader and a ledger that
// added up the refusals of separate faults. It is here so that the claim "a member refuses every
// request while a peer's data replies are dropped" has a test that can fail.
func TestAMemberKeepsServingWhileAPeersDataRepliesAreDropped(t *testing.T) {
	h3Gate(t)
	// from and to index the members as leader, follower, other follower.
	rows := []struct {
		name     string
		from, to int
	}{
		{"leader loses a follower's answers", 0, 1},
		{"follower loses the leader's answers", 1, 0},
		{"follower loses the other follower's answers", 1, 2},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := ledgerSetup(t, 2, scheduleClusterOptions())
			members := []string{c.AwaitLeader(10 * time.Second)}
			for _, id := range c.IDs() {
				if id != members[0] {
					members = append(members, id)
				}
			}
			from, to := members[row.from], members[row.to]
			owned := map[string][]string{}
			for _, owner := range members {
				owned[owner] = h3Owned(t, c, owner, 2, "bug1026-"+owner, "")
			}
			l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: owned[to][0]})

			for _, via := range members {
				for _, owner := range members {
					for _, id := range owned[owner] {
						bug1026Served(t, l, c, via, id, true, quorumFailoverBudget)
						bug1026Served(t, l, c, via, id, false, quorumFailoverBudget)
					}
				}
			}

			l.Fault(fmt.Sprintf("drop-replies %s->%s data (leader %s)", from, to, members[0]))
			c.DropReplies(from, to, transport.ChannelData, true)
			began := time.Now()
			rounds, lostAnswers := 0, 0
			for time.Since(began) < bug1026Bound+time.Second {
				for _, via := range members {
					for _, owner := range members {
						for _, id := range owned[owner] {
							if via == from && owner == to {
								// The forward reaches to and its answer is dropped: sent once, for the
								// ledger to judge the refusal's code, and not required to be served.
								for _, write := range []bool{true, false} {
									if bug1026Send(l, c, via, id, write) != nil {
										lostAnswers++
									}
								}
								continue
							}
							bug1026Served(t, l, c, via, id, true, bug1026Bound)
							bug1026Served(t, l, c, via, id, false, bug1026Bound)
						}
					}
				}
				rounds++
			}
			held := time.Since(began)
			c.DropReplies(from, to, transport.ChannelData, false)
			l.Fault(fmt.Sprintf("undo drop-replies %s->%s", from, to))
			t.Logf("the fault was held for %s over %d rounds; %d requests through %s to the pairs of %s lost their answer", held.Round(time.Millisecond), rounds, lostAnswers, from, to)

			for _, verdict := range l.Check(context.Background(), c, harness.CheckOptions{Settle: 20 * time.Second}) {
				if !verdict.OK {
					t.Errorf("%s was violated: %s (after %+v)", verdict.Name, verdict.Detail, verdict.After)
				}
			}
		})
	}
}
