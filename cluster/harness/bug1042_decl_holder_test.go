package harness_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1042Send is one upsert or one read of id through via, with a deadline of its own. A read
// answered NOT_FOUND was served.
func bug1042Send(c *harness.Cluster, via, id string, seq int64, write bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if write {
		_, err := c.Node(via).Upsert(ctx, proofDB, ledgerBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "bug1042"}, {Key: "seq", Value: seq}})
		return err
	}
	_, err := c.Node(via).Get(ctx, proofDB, ledgerBucket, id)
	var coded *cluster.Error
	if errors.As(err, &coded) && coded.Code == cluster.CodeNotFound {
		return nil
	}
	return err
}

// TestAColdMemberNamesTheDeclarationHolderWhileItsAnswersAreDropped is the BUG-1042 reproduction:
// the BUG-1026 row (TestAMemberKeepsServingWhileAPeersDataRepliesAreDropped) without its warm-up
// loop. A member that has never read the bucket's declaration loses the data-channel answers of
// the member that holds it, for longer than the ledger's 3 s bound.
//
// The declaration has one source, the owner of its slot (a copy cannot be proved current), so the
// cold member refuses the bucket for as long as the fault holds, DECL_UNAVAILABLE, which a driver
// retries. What the refusal must do is
// say which member holds the declaration, in which slot, and what to run; before the fix it read
// 'looking up bucket ...: declaration unavailable: reading bucket ... from <node>: <transport
// error>' and named no fix. Once the answers flow again the same member serves the bucket.
func TestAColdMemberNamesTheDeclarationHolderWhileItsAnswersAreDropped(t *testing.T) {
	h3Gate(t)
	c := ledgerSetup(t, 2, scheduleClusterOptions())
	leader := c.AwaitLeader(10 * time.Second)
	// The declaration is the _buckets document keyed by the bucket's name. Asking for its owner
	// reads no declaration (the system bucket's is compiled in), so no cache is warmed here.
	holder, _, err := c.Node(leader).Owner(proofCtx(t), proofDB, "_buckets", ledgerBucket)
	if err != nil {
		t.Fatalf("placing the declaration of %s: %v", ledgerBucket, err)
	}
	slot, err := wire.PlacementOf(proofDB, "_buckets", ledgerBucket)
	if err != nil {
		t.Fatalf("the slot of the declaration of %s: %v", ledgerBucket, err)
	}
	// The cold member: not the holder, and not the leader, which created the bucket.
	cold := ""
	for _, id := range c.IDs() {
		if id != holder && id != leader {
			cold = id
			break
		}
	}
	if cold == "" {
		t.Fatalf("no member besides the holder %s and the leader %s", holder, leader)
	}

	c.DropReplies(cold, holder, transport.ChannelData, true)
	began := time.Now()
	named, sent := 0, 0
	for round := int64(0); time.Since(began) < bug1026Bound+time.Second; round++ {
		for _, write := range []bool{true, false} {
			sent++
			err := bug1042Send(c, cold, fmt.Sprintf("bug1042-%d", round%4), round, write)
			var refusal *cluster.Error
			if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable {
				// Served, or refused for another reason (a lease round that ran late): not this row's case.
				continue
			}
			named++
			for _, want := range []string{
				"is stored on " + holder, fmt.Sprintf("_buckets slot %d", slot), holder + " did not answer",
				"Nothing was written", "Run 'nodes'", "'status'",
			} {
				if !strings.Contains(refusal.Message, want) {
					t.Fatalf("a DECL_UNAVAILABLE through %s while the answers of %s are dropped lacks %q:\n%s", cold, holder, want, refusal.Message)
				}
			}
		}
	}
	held := time.Since(began)
	c.DropReplies(cold, holder, transport.ChannelData, false)
	t.Logf("the fault was held for %s: %d of %d requests through %s were refused DECL_UNAVAILABLE, each naming %s and slot %d", held.Round(time.Millisecond), named, sent, cold, holder, slot)
	if named == 0 {
		t.Fatalf("no request through %s was refused DECL_UNAVAILABLE while the answers of %s were dropped: the row did not reach its case (was the declaration cached on %s?)", cold, holder, cold)
	}

	for _, write := range []bool{true, false} {
		verb := "read"
		if write {
			verb = "write"
		}
		c.Await(fmt.Sprintf("a %s through %s to be served once the answers of %s flow again", verb, cold, holder), quorumFailoverBudget, func() bool {
			err := bug1042Send(c, cold, "bug1042-0", 1000, write)
			if err != nil {
				t.Logf("%s through %s after the fault was refused: %v", verb, cold, err)
			}
			return err == nil
		})
	}
}
