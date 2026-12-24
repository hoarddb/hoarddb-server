package harness_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestDeclUnavailableIsANamedRefusalButNotForever: BUG-1002. DECL_UNAVAILABLE is the refusal a
// node gives when it holds no cached declaration while the node that stores it is out, so a
// fault may cause it and the ledger must not call it unnamed; a node that answers nothing else
// is still flagged.
// [BREAK: namedRefusals without DECL_UNAVAILABLE]
func TestDeclUnavailableIsANamedRefusalButNotForever(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	brief := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	for range 2 {
		brief.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n3", Code: cluster.CodeDeclUnavailable, ViaRunning: true})
	}
	brief.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "ada", Seq: 1, Via: "n3", ServedBy: "n3", ViaRunning: true})
	if verdict := judge(t, brief, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("a short run of DECL_UNAVAILABLE was judged %+v, want OK", verdict)
	}
	endless := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	began := time.Unix(1_800_000_000, 0)
	for i := range 4 {
		endless.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n3", Code: cluster.CodeDeclUnavailable, ViaRunning: true, At: began.Add(time.Duration(i) * 100 * time.Millisecond)})
	}
	if verdict := verdictNamed(t, endless.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, MaxRefusedFor: 250 * time.Millisecond}), harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("DECL_UNAVAILABLE answers for 300ms in a row with a bound of 250ms were judged %+v", verdict)
	}
}

// TestARestartedNodeAnswersDeclUnavailableOnlyWhileTheDeclarationOwnerIsOut: BUG-1002, the
// product side of the rule. A restarted node has an empty declaration cache. While the node
// that stores the bucket's declaration is out and not yet committed down, a write through the
// restarted node is refused DECL_UNAVAILABLE, the coded refusal, and nothing
// else; when the declaration's node is back the same write is acknowledged. The ledger judges
// the whole run clean.
func TestARestartedNodeAnswersDeclUnavailableOnlyWhileTheDeclarationOwnerIsOut(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{NoDetection: true})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	probe := c.Node(c.IDs()[0])
	var dbID uint64
	for _, database := range probe.State().Databases {
		if database.Name == proofDB {
			dbID = uint64(database.ID)
		}
	}
	encName, err := store.EncodeComponent(ledgerBucket)
	if err != nil {
		t.Fatal(err)
	}
	declSlot := storage.SlotOf(storage.PlacementKey(proofDB, "_buckets", encName))
	declOwner, ok := probe.OwnerOfSlot(declSlot, dbID)
	if !ok {
		t.Fatalf("slot %d, which holds the declaration of %s.%s, has no owner", declSlot, proofDB, ledgerBucket)
	}
	var cold string
	for _, id := range c.IDs() {
		if id != declOwner {
			cold = id
			break
		}
	}

	// BUG-1135: with two of three members out the restarted node never learns a commit index, so it
	// applies only what its Raft snapshot holds. Whether a snapshot covering the database existed
	// was chance (snapshot_threshold 128 entries); one run waited 30 s for a state that never came.
	// The test is about an empty declaration cache, not a missing state, so snapshot first.
	if err := c.Node(cold).TakeRaftSnapshot(); err != nil {
		t.Fatalf("taking a Raft snapshot on %s: %v", cold, err)
	}
	l.Fault("kill " + cold + " and " + declOwner + ", restart " + cold)
	c.Kill(cold)
	c.Kill(declOwner)
	c.RestartUnsynced(cold)
	c.Await(cold+" to hold the committed state again", 30*time.Second, func() bool {
		for _, database := range c.Node(cold).State().Databases {
			if database.Name == proofDB {
				return true
			}
		}
		return false
	})
	c.AwaitLeases(30 * time.Second)

	write := func(id string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := l.Write(ctx, c, cold, "w", id)
		return err
	}
	refused := 0
	for i := range 5 {
		err := write(fmt.Sprintf("cold-%d", i))
		var coded *cluster.Error
		switch {
		case err == nil:
			t.Fatalf("a write through %s, restarted with no cached declaration while %s is out, was acknowledged", cold, declOwner)
		case errors.As(err, &coded) && coded.Code == cluster.CodeDeclUnavailable:
			refused++
		case errors.As(err, &coded) && (coded.Code == cluster.CodeLeaseLapsed || coded.Code == cluster.CodeNoQuorum):
			// The kill of two members can cost the survivors a lease round; the next write asks again.
			// sleep-lint:allow retry backoff between attempts of a loop bounded to five writes; the next write asks the lease round again
			time.Sleep(200 * time.Millisecond)
		default:
			t.Fatalf("a write through %s while %s is out was refused %v, want DECL_UNAVAILABLE", cold, declOwner, err)
		}
	}
	if refused == 0 {
		t.Fatalf("no write through %s was refused DECL_UNAVAILABLE while %s was out: the test judged nothing", cold, declOwner)
	}

	l.Fault("restart " + declOwner)
	c.Restart(declOwner)
	deadline := time.Now().Add(20 * time.Second)
	for err := write("warm"); err != nil; err = write("warm") {
		if time.Now().After(deadline) {
			t.Fatalf("20 s after %s returned a write through %s is still refused: %v", declOwner, cold, err)
		}
		// sleep-lint:allow polling interval inside a loop that already has a 20 s deadline
		time.Sleep(100 * time.Millisecond)
	}
	if verdict := judge(t, l, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Errorf("DECL_UNAVAILABLE while the declaration's node was out, then an acknowledged write: the ledger says %s", verdict.Detail)
	}
}
