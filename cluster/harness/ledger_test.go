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
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/internal/hostslowness"
)

// ledgerBucket is the bucket proofIDsOwnedBy places ids in.
const ledgerBucket = proofBucket

// ledgerSetup forms three voters with a database of replication factor rf and a bucket
// that declares the name and seq fields the ledger writes.
func ledgerSetup(t *testing.T, rf int, opts harness.Options) *harness.Cluster {
	t.Helper()
	return ledgerSetupN(t, 3, rf, opts)
}

// ledgerSetupN is ledgerSetup for a ring of n nodes (the wide schedule also runs a lone member).
func ledgerSetupN(t *testing.T, nodes, rf int, opts harness.Options) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, nodes, opts)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, rf); err != nil {
		t.Fatalf("creating the RF=%d database: %v", rf, err)
	}
	c.AwaitConverged(10 * time.Second)
	// A DDL fills the Raft log, and on a disk where each append costs a sync the lease rounds
	// that follow can run late, so the next write is refused NO_QUORUM or LEASE_LAPSED by a
	// healthy cluster (BUG-0899). The bucket's declaration insert is such a write, and it can
	// also come back UNAVAILABLE with an outcome the refusal itself calls safe to repeat, or
	// DECL_UNAVAILABLE while a member has not yet applied the latest membership change
	// (BUG-1105). The tests that start here are not about any of those, so the bucket is
	// created on a servable cluster and sent again on those answers, and the tests start on a
	// servable cluster.
	c.AwaitLeases(30 * time.Second)
	if err := ledgerRetrySetup(c, func() error {
		_, createErr := leader.CreateBucket(proofCtx(t), proofDB, ledgerBucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "seq", Type: "int"})
		return createErr
	}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	// The first test step may kill a node: let each node's pass over the new database and bucket end
	// first, or the node comes back to thousands of pairs it must pull one at a time (BUG-1011).
	c.AwaitSeedPassesCurrent(30 * time.Second)
	return c
}

// ledgerRetrySetup is proofRetryTransient for a setup step that is safe to repeat: it also
// sends again on UNAVAILABLE, which a declaration insert answers when its outcome is unknown,
// and on DECL_UNAVAILABLE, which a node answers with nothing done while it has not yet applied
// the latest membership change (BUG-1105).
func ledgerRetrySetup(c *harness.Cluster, send func() error) error {
	var last error
	for range 20 {
		last = send()
		var refusal *cluster.Error
		safeToRepeat := errors.As(last, &refusal) && (refusal.Code == cluster.CodeUnavailable || refusal.Code == cluster.CodeDeclUnavailable)
		if last == nil || !safeToRepeat && !harness.IsTransientRefusal(last) {
			return last
		}
		c.AwaitLeases(30 * time.Second)
	}
	return last
}

// TestLedgerRetrySetupRepeatsADeclUnavailableRefusal: BUG-1105. A node that has not yet
// applied the latest membership change refuses a create bucket DECL_UNAVAILABLE and says
// nothing was done and to retry, so setup sends again rather than failing the test.
func TestLedgerRetrySetupRepeatsADeclUnavailableRefusal(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{})
	sends := 0
	err := ledgerRetrySetup(c, func() error {
		sends++
		if sends == 1 {
			return &cluster.Error{Code: cluster.CodeDeclUnavailable, Message: "declaration unavailable, retry"}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("setup returned %v after a DECL_UNAVAILABLE refusal that asked for a retry, want nil", err)
	}
	if sends != 2 {
		t.Fatalf("setup sent %d times, want 2: the refusal once, then success", sends)
	}
}

// recordingTB is a test whose failures and log lines are kept instead of failing the run,
// so a test of the judge can assert what the judge said.
type recordingTB struct {
	testing.TB
	errors, logs []string
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}
func (r *recordingTB) Logf(format string, args ...any) {
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

// TestAnInsertNamesTheOwnerThatOrderedIt: a write through a node that does not own the
// pair is forwarded, and the answer names the owner that ordered it, not the entry node.
func TestAnInsertNamesTheOwnerThatOrderedIt(t *testing.T) {
	c := proofSetup(t, harness.Options{})
	_, owner, copyNode, outsider := proofID(t, c, "served")
	ids := proofIDsOwnedBy(t, c, owner, copyNode, "served", 3)
	for i, via := range []string{outsider, copyNode, owner} {
		got := proofInsert(t, c, via, ids[i], "Ada")
		if got.ServedBy != owner {
			t.Fatalf("an insert through %s was ordered by %q, want the owner %s", via, got.ServedBy, owner)
		}
	}
}

// TestTheLedgerRecordsAcksObservationsAndEvents: what a client wrote and read is kept in
// order, and a read returns the counter in the body, not a log position.
func TestTheLedgerRecordsAcksObservationsAndEvents(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	ids := proofIDsOwnedBy(t, c, "n1", "n2", "rec", 3)
	if o, _, err := c.Node("n1").Owner(proofCtx(t), proofDB, ledgerBucket, ids[0]); err != nil || o != "n1" {
		t.Fatalf("the ids are placed for owner n1, got %q (err %v)", o, err)
	}
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: ids[0]})
	ctx := proofCtx(t)
	// Burn two seqs on other ids so the counter and the log position cannot be equal by chance.
	for _, id := range ids[:2] {
		if _, err := l.Write(ctx, c, "n3", "ada", id); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
	}
	l.Fault("kill n3-not-really")
	l.Note(c, "after the writes")
	if _, err := l.Write(ctx, c, "n1", "bea", ids[2]); err != nil {
		t.Fatalf("write: %v", err)
	}
	seq, err := l.Read(ctx, c, "n2", "ada", ids[1])
	if err != nil || seq != 2 {
		t.Fatalf("read of ada's second write: seq %d err %v, want 2", seq, err)
	}
	if seq, err = l.Read(ctx, c, "n1", "bea", ids[2]); err != nil || seq != 1 {
		t.Fatalf("read of bea's first write: seq %d err %v, want 1", seq, err)
	}
	if seq, err = l.Read(ctx, c, "n1", "bea", "absent"); err == nil || seq != -1 {
		t.Fatalf("read of an absent id: seq %d err %v, want -1 and NOT_FOUND", seq, err)
	}
	acks, obs, events := l.Acks(), l.Obs(), l.Events()
	if len(acks) != 3 || len(obs) != 3 || len(events) != 2 {
		t.Fatalf("recorded %d acks, %d observations, %d events, want 3, 3, 2", len(acks), len(obs), len(events))
	}
	if acks[0].Client != "ada" || acks[0].Seq != 1 || acks[1].Seq != 2 || acks[2].Client != "bea" || acks[2].Seq != 1 {
		t.Fatalf("acks out of order or misnumbered: %+v", acks)
	}
	if acks[0].Via != "n3" || acks[0].ServedBy != "n1" || acks[0].RF != 2 || acks[0].Outcome != machine.OutcomeApplied || acks[0].Copies != 2 || len(acks[0].Running) != 3 {
		t.Fatalf("ack 0 is %+v, want entry n3, owner n1, RF 2, applied/2, three running", acks[0])
	}
	if obs[2].Code != cluster.CodeNotFound || obs[2].Seq != -1 {
		t.Fatalf("the absent read was recorded as %+v, want NOT_FOUND and seq -1", obs[2])
	}
	if obs[0].ServedBy != "n1" || !obs[0].ViaRunning {
		t.Fatalf("the first read was recorded as %+v, want served by the owner n1 from a running node", obs[0])
	}
	if events[0].What != "kill n3-not-really" || events[0].Sampled || !events[1].Sampled || events[1].Epoch == 0 || len(events[1].Positions) != 3 {
		t.Fatalf("events are %+v, want the fault then a sample with the epoch and three positions", events)
	}
	if events[1].Positions["n1"].Seq < 1 {
		t.Fatalf("the sample saw the probe pair of the owner at %+v after a write to the pair", events[1].Positions["n1"])
	}
}

// ledgerIDOwnedBy returns an id whose slot the committed table gives to owner.
func ledgerIDOwnedBy(t *testing.T, c *harness.Cluster, owner, seed string) string {
	t.Helper()
	for i := 0; i < 5000; i++ {
		id := fmt.Sprintf("%s-%d", seed, i)
		if got, _, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), proofDB, ledgerBucket, id); err == nil && got == owner {
			return id
		}
	}
	t.Fatalf("no id owned by %s", owner)
	return ""
}

func verdictNamed(t *testing.T, verdicts []harness.Verdict, name string) harness.Verdict {
	t.Helper()
	for _, v := range verdicts {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no verdict named %q in %+v", name, verdicts)
	return harness.Verdict{}
}

// TestNoAckedWriteLostFailsOnAMissingIdAndExcusesTheDeclaredOne: with one copy per slot,
// killing the owner after its ack loses the write. Undeclared, that is a violation that
// names the id and the kill; declared, the verdict holds and the loss is printed.
func TestNoAckedWriteLostFailsOnAMissingIdAndExcusesTheDeclaredOne(t *testing.T) {
	c := ledgerSetup(t, 1, harness.Options{FastDetection: true})
	victim := "n2"
	id := ledgerIDOwnedBy(t, c, victim, "lost")
	rec := &recordingTB{TB: t}
	l := harness.NewLedger(rec, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	if _, err := l.Write(proofCtx(t), c, "n1", "ada", id); err != nil {
		t.Fatalf("write: %v", err)
	}
	l.Fault("kill " + victim)
	c.Kill(victim)

	verdict := verdictNamed(t, l.Check(proofCtx(t), c, harness.CheckOptions{Settle: time.Second}), harness.InvNoAckedWriteLost)
	if verdict.OK || !strings.Contains(verdict.Detail, id) || verdict.After == nil || verdict.After.What != "kill "+victim {
		t.Fatalf("an acked write on a killed single copy was judged %+v, want a violation naming %s and the kill", verdict, id)
	}

	rec.logs = nil
	verdicts := l.Check(proofCtx(t), c, harness.CheckOptions{Settle: time.Second, Lost: map[string]string{id: "RF 1 owner killed"}})
	verdict = verdictNamed(t, verdicts, harness.InvNoAckedWriteLost)
	if !verdict.OK || len(verdict.Excused) != 1 || !strings.Contains(verdict.Excused[0], id+": acked applied/1 via n1") || !strings.HasSuffix(verdict.Excused[0], "excused: RF 1 owner killed") {
		t.Fatalf("the declared loss was judged %+v, want OK with the id printed in Excused", verdict)
	}
	if joined := strings.Join(rec.logs, "\n"); !strings.Contains(joined, id) || !strings.Contains(joined, "RF 1 owner killed") {
		t.Fatalf("the declared loss set was not logged: %q", joined)
	}
}

// TestNoAckedWriteLostReportNamesEachNodesAnswerAndLateOutcome: BUG-1080 item 1. The report of
// an unreadable write lists, per node, the answer it gave (its code, or "not found") and says
// whether the write turned up inside the late grace; this write is never written, so every
// node answers not found and it never turns up.
func TestNoAckedWriteLostReportNamesEachNodesAnswerAndLateOutcome(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "never", Seq: 1, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, Via: "n1", ServedBy: "n1"})
	verdict := verdictNamed(t, l.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond}), harness.InvNoAckedWriteLost)
	if verdict.OK {
		t.Fatalf("a write that never turned up was judged %+v, want a violation", verdict)
	}
	for _, node := range c.IDs() {
		want := fmt.Sprintf("a read through %s answered: not found", node)
		if !strings.Contains(verdict.Detail, want) {
			t.Fatalf("the verdict %q does not report %s's answer as %q", verdict.Detail, node, want)
		}
	}
	if !strings.Contains(verdict.Detail, "still unreadable") {
		t.Fatalf("the verdict %q does not say the write never turned up inside the late grace", verdict.Detail)
	}
}

// judge runs Check with a short settle on a ledger whose acks were fed by hand and so are
// not on the cluster, and returns the verdict of one invariant.
func judge(t *testing.T, l *harness.Ledger, c *harness.Cluster, name string) harness.Verdict {
	t.Helper()
	return verdictNamed(t, l.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond}), name)
}

// TestAStaleReadFailsAtTheMomentItIsSeen: seq 5 then seq 3 for one client and id fails the
// test when the second is recorded, naming both nodes and the fault before it; an equal
// re-read is not a regression.
func TestAStaleReadFailsAtTheMomentItIsSeen(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	rec := &recordingTB{TB: t}
	l := harness.NewLedger(rec, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: 5, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if len(rec.errors) != 0 {
		t.Fatalf("a first read failed the test: %v", rec.errors)
	}
	l.Fault("partition n1|n2,n3")
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: 3, Via: "n2", ServedBy: "n3", ViaRunning: true})
	if len(rec.errors) != 1 {
		t.Fatalf("a read of seq 3 after seq 5 raised %d failures at once, want 1: %v", len(rec.errors), rec.errors)
	}
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: 3, Via: "n2", ServedBy: "n3", ViaRunning: true})
	if len(rec.errors) != 1 {
		t.Fatalf("an equal re-read failed the test: %v", rec.errors)
	}
	verdict := judge(t, l, c, harness.InvReadsMonotone)
	for _, want := range []string{`"ada"`, " x ", "seq 3", "seq 5", "served by n1", "served by n3"} {
		if !strings.Contains(verdict.Detail, want) {
			t.Fatalf("the verdict %q does not contain %q", verdict.Detail, want)
		}
	}
	if verdict.OK || verdict.After == nil || verdict.After.What != "partition n1|n2,n3" {
		t.Fatalf("the verdict is %+v, want a violation after the partition", verdict)
	}
	if !strings.Contains(rec.errors[0], "partition n1|n2,n3") {
		t.Fatalf("the online failure %q does not name the fault before it", rec.errors[0])
	}
}

// TestTwoOwnersAckingOneIdAtOneEpochIsAViolation: two tails at one epoch; one owner at two
// epochs is a handoff and fine.
func TestTwoOwnersAckingOneIdAtOneEpochIsAViolation(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "handoff", Seq: 1, Pos: cluster.Position{Epoch: 2, Seq: 1}, ServedBy: "n1", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedAck(harness.Ack{Client: "ada", ID: "handoff", Seq: 2, Pos: cluster.Position{Epoch: 3, Seq: 1}, ServedBy: "n2", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	if verdict := judge(t, l, c, harness.InvOneTailPerPair); !verdict.OK {
		t.Fatalf("a handoff across epochs was judged %+v", verdict)
	}
	// One owner acking twice at one epoch is an ordinary run of writes, not two tails.
	l.FeedAck(harness.Ack{Client: "ada", ID: "steady", Seq: 3, Pos: cluster.Position{Epoch: 3, Seq: 1}, ServedBy: "n1", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedAck(harness.Ack{Client: "ada", ID: "steady", Seq: 4, Pos: cluster.Position{Epoch: 3, Seq: 2}, ServedBy: "n1", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	if verdict := judge(t, l, c, harness.InvOneTailPerPair); !verdict.OK {
		t.Fatalf("one owner acknowledging an id twice at one epoch was judged %+v", verdict)
	}
	l.Fault("partition n1|n2,n3")
	l.FeedAck(harness.Ack{Client: "bea", ID: "split", Seq: 1, Pos: cluster.Position{Epoch: 3, Seq: 4}, ServedBy: "n1", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedAck(harness.Ack{Client: "bea", ID: "split", Seq: 2, Pos: cluster.Position{Epoch: 3, Seq: 4}, ServedBy: "n2", Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	verdict := judge(t, l, c, harness.InvOneTailPerPair)
	if verdict.OK || !strings.Contains(verdict.Detail, "split") || !strings.Contains(verdict.Detail, "epoch 3") || !strings.Contains(verdict.Detail, "n1 and n2") || verdict.After == nil || verdict.After.What != "partition n1|n2,n3" {
		t.Fatalf("two owners at epoch 3 were judged %+v", verdict)
	}
}

// TestAppliedWithAMinorityOfCopiesIsAViolation: the outcome word must agree with the copies.
func TestAppliedWithAMinorityOfCopiesIsAViolation(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	good := []harness.Ack{
		{ID: "a", Seq: 1, Outcome: machine.OutcomeApplied, Copies: 2, RF: 3},
		{ID: "b", Seq: 2, Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 3},
		{ID: "c", Seq: 3, Outcome: machine.OutcomeUnknown, Copies: 1, RF: 3},
	}
	for _, ack := range good {
		ack.Client = "ada"
		l.FeedAck(ack)
	}
	if verdict := judge(t, l, c, harness.InvAckVocabularySound); !verdict.OK {
		t.Fatalf("sound answers were judged %+v", verdict)
	}
	for _, bad := range []harness.Ack{
		{ID: "d", Seq: 4, Outcome: machine.OutcomeApplied, Copies: 1, RF: 3},
		{ID: "e", Seq: 5, Outcome: machine.OutcomeAppliedDegraded, Copies: 2, RF: 3},
		{ID: "f", Seq: 6, Outcome: machine.OutcomeAppliedDegraded, Copies: 0, RF: 3},
	} {
		fresh := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
		bad.Client = "ada"
		fresh.FeedAck(bad)
		if verdict := judge(t, fresh, c, harness.InvAckVocabularySound); verdict.OK || !strings.Contains(verdict.Detail, bad.ID) {
			t.Fatalf("%s %v/%d at RF 3 was judged %+v", bad.ID, bad.Outcome, bad.Copies, verdict)
		}
	}
	both := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	both.FeedAck(harness.Ack{Client: "ada", ID: "g", Seq: 7, Outcome: machine.OutcomeUnknown, Copies: 1, RF: 3})
	both.FeedAck(harness.Ack{Client: "ada", ID: "g", Seq: 7, Outcome: machine.OutcomeApplied, Copies: 2, RF: 3})
	if verdict := judge(t, both, c, harness.InvAckVocabularySound); verdict.OK || !strings.Contains(verdict.Detail, "both unknown and applied") {
		t.Fatalf("an unknown beside an applied of one request was judged %+v", verdict)
	}
}

// TestADeadlineFromARunningNodeIsAViolationAndFromAKilledNodeIsNot: I5 separates a node that
// is down, whose clients time out by contract, from one that is up and owes a named code.
func TestADeadlineFromARunningNodeIsAViolationAndFromAKilledNodeIsNot(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	const deadline = "context deadline exceeded"
	killed := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	killed.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Text: deadline, ViaRunning: false})
	killed.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n2", Code: cluster.CodeNoQuorum, ViaRunning: true})
	killed.FeedObs(harness.Obs{Client: "ada", ID: "y", Seq: -1, Via: "n2", Code: cluster.CodeNotFound, ViaRunning: true})
	if verdict := judge(t, killed, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("a dead node's deadline and a live node's NO_QUORUM were judged %+v", verdict)
	}
	running := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	running.Fault("partition n1|n2,n3")
	running.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Text: deadline, ViaRunning: true})
	verdict := judge(t, running, c, harness.InvRefusalsAreNamed)
	if verdict.OK || !strings.Contains(verdict.Detail, "n1") || !strings.Contains(verdict.Detail, deadline) || verdict.After == nil || verdict.After.What != "partition n1|n2,n3" {
		t.Fatalf("a live node's bare deadline was judged %+v", verdict)
	}
	unnamed := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	unnamed.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeSeqGap, ViaRunning: true})
	if verdict := judge(t, unnamed, c, harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("a live node's SEQ_GAP was judged %+v, want a violation: it is not a refusal a fault may cause", verdict)
	}
	// The bound is a time: 500 refusals inside three seconds are a fast client meeting a short
	// fault, and three refusals spread over more than three seconds are a node that serves nothing.
	began := time.Unix(1_800_000_000, 0)
	burst := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	for i := range 500 {
		burst.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: began.Add(time.Duration(i) * 4 * time.Millisecond)})
	}
	if verdict := judge(t, burst, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("500 refusals in a row inside 3 s were judged %+v, want OK: the bound is a time, not a count", verdict)
	}
	endless := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	for i := range 3 {
		endless.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: began.Add(time.Duration(i) * 1600 * time.Millisecond)})
	}
	// HostSlowness 1 pins the bound to 3 s: on a loaded host the measured factor would scale the
	// slack and 3.2 s would pass, which says nothing about the bound's shape (BUG-1132).
	endlessVerdict := verdictNamed(t, endless.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, HostSlowness: 1}), harness.InvRefusalsAreNamed)
	if endlessVerdict.OK || !strings.Contains(endlessVerdict.Detail, "n1 refused every request for 3.2s (3 in a row), longer than 3s") {
		t.Fatalf("three refusals in a row over 3.2 s were judged %+v, want a violation naming the node and the time", endlessVerdict)
	}
}

// TestCheckJudgesARowByTheHostRecordTheLedgerReadWithIt: I5's default bound takes its host
// slowness from the run itself (BUG-1132). The ledger reads the process's host usage with
// every refusal and every fault (LedgerOptions.HostUsage; the kernel's run-queue account by
// default), and Check stretches a row's 0.9 s slack by the waiting inside that row: no probe,
// and nothing measured at Check, where the second fix read the test's own goroutines as load.
// Break: pass one process-wide factor to every row, stop reading the usage in FeedObs or in
// Fault, or ignore CheckOptions.HostSlowness when a row pins it.
func TestCheckJudgesARowByTheHostRecordTheLedgerReadWithIt(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	began := time.Unix(1_800_000_000, 0)
	// The fake record: every reading is a minute of history plus what the test set.
	var cpu, waited time.Duration
	read := func() hostslowness.Usage {
		return hostslowness.Usage{CPU: time.Minute + cpu, Waited: time.Minute + waited}
	}
	refuse := func(l *harness.Ledger, at time.Time, ranBy, waitedBy time.Duration) {
		cpu, waited = ranBy, waitedBy
		l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: at})
	}
	// row is a ledger with refusals at 0, 1.5 s and lasted, the process having run 2 s by the
	// end and waited waitedBy for a CPU.
	row := func(lasted, waitedBy time.Duration) *harness.Ledger {
		l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, HostUsage: read})
		refuse(l, began, 0, 0)
		refuse(l, began.Add(1500*time.Millisecond), time.Second, waitedBy/2)
		refuse(l, began.Add(lasted), 2*time.Second, waitedBy)
		return l
	}
	verdictOf := func(l *harness.Ledger, opts harness.CheckOptions) harness.Verdict {
		opts.Settle = 50 * time.Millisecond
		return verdictNamed(t, l.Check(proofCtx(t), c, opts), harness.InvRefusalsAreNamed)
	}
	if verdict := verdictOf(row(3500*time.Millisecond, 2*time.Second), harness.CheckOptions{}); !verdict.OK {
		t.Errorf("a 3.5 s row during which the host kept the process waiting as long as it ran (bound 3.9 s) was judged %+v, want OK", verdict)
	}
	if verdict := verdictOf(row(3030*time.Millisecond, 0), harness.CheckOptions{}); verdict.OK || !strings.Contains(verdict.Detail, "n1 refused every request for 3.03s (3 in a row), longer than 3s") {
		t.Errorf("a 3.03 s row during which the process never waited for a CPU was judged %+v, want it held to exactly 3 s", verdict)
	}
	if verdict := verdictOf(row(4700*time.Millisecond, 18*time.Second), harness.CheckOptions{}); !verdict.OK {
		t.Errorf("a 4.7 s row on a host ten times as slow (capped at 3: bound 4.8 s) was judged %+v, want OK", verdict)
	}
	if verdict := verdictOf(row(4900*time.Millisecond, 18*time.Second), harness.CheckOptions{}); verdict.OK || !strings.Contains(verdict.Detail, "longer than 4.8s") {
		t.Errorf("a 4.9 s row on a host ten times as slow was judged %+v, want it held to the cap, 4.8 s", verdict)
	}
	if verdict := verdictOf(row(3500*time.Millisecond, 18*time.Second), harness.CheckOptions{HostSlowness: 1}); verdict.OK || !strings.Contains(verdict.Detail, "longer than 3s") {
		t.Errorf("a 3.5 s row judged at a pinned host slowness of 1 was judged %+v, want 3 s whatever the record says", verdict)
	}
	// A row timed from a fault starts its record at the fault: the ledger reads the usage there too.
	afterFault := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, HostUsage: read})
	now := time.Now()
	refuse(afterFault, now.Add(-time.Second), 0, 0)
	cpu, waited = 10*time.Second, 10*time.Second
	afterFault.Fault("restart n2")
	refuse(afterFault, now.Add(3500*time.Millisecond), 12*time.Second, 12*time.Second)
	if verdict := verdictOf(afterFault, harness.CheckOptions{}); !verdict.OK {
		t.Errorf("a 3.5 s row from its fault, the host keeping the process waiting as long as it ran since that fault (bound 3.9 s), was judged %+v, want OK", verdict)
	}
}

// TestTheLedgerRecordsWhenARequestWasAskedAndWhetherTheClientGaveUp: I5 counts a refusal that
// came back only because the client's deadline ran out from when the request was asked
// (BUG-1132), so the ledger must record both for its own calls. A call whose deadline has
// already passed is the shortest such call there is.
// Break: stop setting Asked or ClientGaveUp in Ledger.Read or Ledger.Write.
func TestTheLedgerRecordsWhenARequestWasAskedAndWhetherTheClientGaveUp(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	for name, call := range map[string]func(ctx context.Context) error{
		"read":  func(ctx context.Context) error { _, err := l.Read(ctx, c, "n1", "ada", "x"); return err },
		"write": func(ctx context.Context) error { _, err := l.Write(ctx, c, "n1", "ada", "x"); return err },
	} {
		before := time.Now()
		expired, cancel := context.WithDeadline(context.Background(), before.Add(-time.Second))
		err := call(expired)
		cancel()
		if err == nil {
			t.Fatalf("a %s whose deadline had passed was served", name)
		}
		seen := l.Obs()
		last := seen[len(seen)-1]
		if !last.ClientGaveUp || last.Asked.Before(before) || last.Asked.After(last.At) {
			t.Errorf("a %s whose deadline had passed was recorded as %+v, want ClientGaveUp and Asked between the call's start (%s) and its answer", name, last, before)
		}
	}
	// A request the node answers inside the client's deadline is the node's own answer.
	if _, err := l.Read(proofCtx(t), c, "n1", "ada", "never-written"); err == nil {
		t.Fatal("a read of an id nobody wrote was served a document")
	}
	seen := l.Obs()
	if last := seen[len(seen)-1]; last.ClientGaveUp {
		t.Errorf("a NOT_FOUND answered inside its deadline was recorded as %+v, want ClientGaveUp false", last)
	}
}

// TestARowJustOverThreeSecondsIsAllowedOnASlowHostAndFlaggedOnAQuietOne: the default
// bound is the 2.1 s stop bound plus 0.9 s of slack, and only the slack may scale with the
// host's measured slowness (BUG-1132). A 3.03 s row is inside a host measured twice as slow
// (the bound becomes 2.1 s + 1.8 s = 3.9 s) and still outside a quiet one (3 s), so scaling
// the slack keeps I5 sharp where the measurement is 1.
func TestARowJustOverThreeSecondsIsAllowedOnASlowHostAndFlaggedOnAQuietOne(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	began := time.Unix(1_800_000_000, 0)
	over := func() *harness.Ledger {
		l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
		for _, after := range []time.Duration{0, 1500 * time.Millisecond, 3030 * time.Millisecond} {
			l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: began.Add(after)})
		}
		return l
	}
	verdictFor := func(hostSlowness float64) harness.Verdict {
		return verdictNamed(t, over().Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, HostSlowness: hostSlowness}), harness.InvRefusalsAreNamed)
	}
	if verdict := verdictFor(2); !verdict.OK {
		t.Fatalf("a 3.03 s row on a host measured twice as slow (bound 3.9 s) was judged %+v, want OK: only the 0.9 s slack scales", verdict)
	}
	if verdict := verdictFor(1); verdict.OK || !strings.Contains(verdict.Detail, "n1 refused every request for 3.03s (3 in a row), longer than 3s") {
		t.Fatalf("the same 3.03 s row on a quiet host (bound 3 s) was judged %+v, want a violation naming the node and the time", verdict)
	}
}

// TestTheLedgerJudgesAnOwnerKillAtRF2AsClean re-states
// TestTheOwnerKilledAtRF2LosesNoWriteBothCopiesAcknowledged through the ledger: every
// invariant holds across an owner kill, a failover and writes after it.
func TestTheLedgerJudgesAnOwnerKillAtRF2AsClean(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{FastDetection: true})
	_, owner, copyNode, outsider := proofID(t, c, "o")
	ids := proofIDsOwnedBy(t, c, owner, copyNode, "ledger", 6)
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: ids[0]})
	ctx := proofCtx(t)
	for _, id := range ids {
		got, err := l.Write(ctx, c, owner, "ada", id)
		if err != nil || got.Outcome != machine.OutcomeApplied || got.CopiesConfirmed != 2 {
			t.Fatalf("before the kill %s answered %v/%d err %v, want applied/2", id, got.Outcome, got.CopiesConfirmed, err)
		}
	}
	l.Note(c, "before the kill")
	epochBefore := c.Node(copyNode).State().Epoch
	l.Fault("kill " + owner)
	c.Kill(owner)
	c.Await("the survivors to commit the owner down (an epoch bump)", 30*time.Second, func() bool {
		for _, id := range []string{copyNode, outsider} {
			if c.Node(id).State().Epoch <= epochBefore {
				return false
			}
		}
		return true
	})
	c.AwaitLeader(10 * time.Second)
	c.AwaitLeases(20 * time.Second)
	l.Note(c, "after the failover")
	for _, via := range []string{copyNode, outsider} {
		for _, id := range ids {
			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := l.Read(ctx, c, via, "bea", id); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("acknowledged write %s is not readable through %s after the failover", id, via)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
	}
	fresh := 0
	for i := 0; fresh < 4; i++ {
		id := fmt.Sprintf("post-%d", i)
		if o, _, err := c.Node(copyNode).Owner(ctx, proofDB, ledgerBucket, id); err != nil || o != copyNode {
			continue
		}
		via := []string{copyNode, outsider}[fresh%2]
		deadline := time.Now().Add(30 * time.Second)
		for {
			got, err := l.Write(ctx, c, via, "ada", id)
			if err == nil {
				if got.Outcome != machine.OutcomeAppliedDegraded || got.CopiesConfirmed != 1 {
					t.Fatalf("write %s through %s answered %v with %d copies, want applied_degraded and 1", id, via, got.Outcome, got.CopiesConfirmed)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("a write of %s through %s was never acknowledged after the failover: %v", id, via, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		fresh++
	}
	l.Note(c, "after the new writes")
	for _, v := range l.Check(ctx, c, harness.CheckOptions{Settle: 20 * time.Second}) {
		if !v.OK {
			t.Errorf("%s was violated: %s (after %+v)", v.Name, v.Detail, v.After)
		}
	}
}

// TestAnAckedWriteThatNeverLandedIsLostBehindAnotherClientsOlderDocument: ada's acked seq 9
// was acknowledged after bea's seq 1, yet the document is bea's seq 1, so ada's write is lost.
// The mirror order, bea acked after ada, is "another client wrote since" and is fine.
func TestAnAckedWriteThatNeverLandedIsLostBehindAnotherClientsOlderDocument(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	ctx := proofCtx(t)
	lost := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	if _, err := lost.Write(ctx, c, "n1", "bea", "x-lost"); err != nil {
		t.Fatalf("write: %v", err)
	}
	lost.FeedAck(harness.Ack{Client: "ada", ID: "x-lost", Seq: 9, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, ServedBy: "n1"})
	verdict := judge(t, lost, c, harness.InvNoAckedWriteLost)
	if verdict.OK || !strings.Contains(verdict.Detail, `"ada" seq 9`) {
		t.Fatalf("ada's later acked seq 9 that never landed was judged %+v, want a violation naming it", verdict)
	}

	later := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	later.FeedAck(harness.Ack{Client: "ada", ID: "x-later", Seq: 9, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, ServedBy: "n1"})
	if _, err := later.Write(ctx, c, "n1", "bea", "x-later"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if verdict := judge(t, later, c, harness.InvNoAckedWriteLost); !verdict.OK {
		t.Fatalf("a document another client acked after ada's was judged %+v, want OK", verdict)
	}
}

// TestTwoWritersOnOneIdAreNotARegression: seq is each writer's own counter. ada reading bea's
// seq 5 and then cea's seq 1 is a new writer's upsert, not a stale read; the same writer going
// from seq 5 to seq 3 still is.
func TestTwoWritersOnOneIdAreNotARegression(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	rec := &recordingTB{TB: t}
	l := harness.NewLedger(rec, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "bea", Seq: 5, Via: "n1", ServedBy: "n1", ViaRunning: true})
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "cea", Seq: 1, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if len(rec.errors) != 0 || !judge(t, l, c, harness.InvReadsMonotone).OK {
		t.Fatalf("cea's seq 1 after bea's seq 5 was judged a regression: %v", rec.errors)
	}
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "bea", Seq: 3, Via: "n2", ServedBy: "n2", ViaRunning: true})
	if len(rec.errors) != 1 || judge(t, l, c, harness.InvReadsMonotone).OK {
		t.Fatalf("bea's seq 3 after bea's seq 5 was not judged a regression: %v", rec.errors)
	}
}

// TestAnAnswerOlderThanWhatTheClientAlreadyHadIsARegression: the handoff promise is "no stale
// read" (HANDOFF_READY: "B is current (no missed write) and A has stopped ordering and answering
// (no stale read)"). So after a served read, NOT_FOUND is a regression; and a client that holds
// an applied (majority) ack for its own seq must not read an older seq of its own writes. An
// applied_degraded ack promises less.
func TestAnAnswerOlderThanWhatTheClientAlreadyHadIsARegression(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	missing := &recordingTB{TB: t}
	l := harness.NewLedger(missing, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Code: cluster.CodeNotFound, Seq: -1, Via: "n1", ViaRunning: true})
	l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Writer: "bea", Seq: 5, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if len(missing.errors) != 0 {
		t.Fatalf("NOT_FOUND before any served read failed the test: %v", missing.errors)
	}
	l.Fault("kill n1")
	l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Code: cluster.CodeNotFound, Seq: -1, Via: "n2", ViaRunning: true})
	verdict := judge(t, l, c, harness.InvReadsMonotone)
	if len(missing.errors) != 1 || verdict.OK || !strings.Contains(verdict.Detail, "NOT_FOUND") || verdict.After == nil || verdict.After.What != "kill n1" {
		t.Fatalf("NOT_FOUND after a served read: online %v, verdict %+v, want one failure naming NOT_FOUND after the kill", missing.errors, verdict)
	}

	own := &recordingTB{TB: t}
	l = harness.NewLedger(own, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "mine", Seq: 5, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedObs(harness.Obs{Client: "bea", ID: "mine", Writer: "ada", Seq: 3, Via: "n1", ViaRunning: true})
	if len(own.errors) != 0 {
		t.Fatalf("another client reading seq 3 failed the test: %v", own.errors)
	}
	l.FeedObs(harness.Obs{Client: "ada", ID: "mine", Writer: "ada", Seq: 3, Via: "n1", ServedBy: "n1", ViaRunning: true})
	verdict = judge(t, l, c, harness.InvReadsMonotone)
	if len(own.errors) != 1 || verdict.OK || !strings.Contains(verdict.Detail, "seq 3") || !strings.Contains(verdict.Detail, "seq 5") {
		t.Fatalf("a read of own seq 3 after an applied ack of seq 5: online %v, verdict %+v", own.errors, verdict)
	}

	degraded := &recordingTB{TB: t}
	l = harness.NewLedger(degraded, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "thin", Seq: 5, Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2})
	l.FeedObs(harness.Obs{Client: "ada", ID: "thin", Writer: "ada", Seq: 3, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if len(degraded.errors) != 0 {
		t.Fatalf("a read below an applied_degraded ack failed the test: %v", degraded.errors)
	}
}

// TestAnAckIsJudgedAgainstTheConcernItAskedFor: I4 reads Ack.Concern. A concern-one write
// answered applied with one copy at RF 2 is sound; the same ack at the default concern, or a
// concern-all ack short of every copy, is not.
// [BREAK: copiesNeeded returns majority(rf) for ConcernOne].
func TestAnAckIsJudgedAgainstTheConcernItAskedFor(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	sound := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	sound.FeedAck(harness.Ack{Client: "ada", ID: "a", Seq: 1, Outcome: machine.OutcomeApplied, Copies: 1, RF: 2, Concern: machine.ConcernOne})
	sound.FeedAck(harness.Ack{Client: "ada", ID: "b", Seq: 2, Outcome: machine.OutcomeApplied, Copies: 3, RF: 3, Concern: machine.ConcernAll})
	if verdict := judge(t, sound, c, harness.InvAckVocabularySound); !verdict.OK {
		t.Fatalf("a concern-one ack with one copy at RF 2 was judged %+v", verdict)
	}
	for _, bad := range []harness.Ack{
		{ID: "c", Seq: 3, Outcome: machine.OutcomeApplied, Copies: 1, RF: 2},
		{ID: "d", Seq: 4, Outcome: machine.OutcomeApplied, Copies: 2, RF: 3, Concern: machine.ConcernAll},
		{ID: "e", Seq: 5, Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2, Concern: machine.ConcernOne},
	} {
		fresh := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
		bad.Client = "ada"
		fresh.FeedAck(bad)
		if verdict := judge(t, fresh, c, harness.InvAckVocabularySound); verdict.OK || !strings.Contains(verdict.Detail, bad.ID) {
			t.Fatalf("%s %v/%d concern %v at RF %d was judged %+v", bad.ID, bad.Outcome, bad.Copies, bad.Concern, bad.RF, verdict)
		}
	}
}

// TestTheLedgerRecordsTheConcernOfAWrite: Write notes the level its options asked for, so a
// concern-one write answered with the copy down is applied/1 and judged sound by I4.
// [BREAK: Ledger.write leaves Ack.Concern unset].
func TestTheLedgerRecordsTheConcernOfAWrite(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{NoDetection: true, NoProbes: true})
	_, owner, copyNode, _ := proofID(t, c, "rc")
	ids := proofIDsOwnedBy(t, c, owner, copyNode, "rc", 2)
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: ids[0]})
	ctx := proofCtx(t)
	// Neither write is about a refusal: a round that runs late on a slow disk, or the election
	// when the copy that is killed led the Raft group, refuses a write for a moment and passes
	// by itself. The ledger records each refused try, and the ack this test reads is the last.
	if err := proofRetryTransient(c, func() error {
		_, writeErr := l.Write(ctx, c, owner, "ada", "rc-warm")
		return writeErr
	}); err != nil {
		t.Fatal(err)
	}
	c.Kill(copyNode)
	c.AwaitLeases(30 * time.Second)
	if err := proofRetryTransient(c, func() error {
		_, writeErr := l.Write(ctx, c, owner, "ada", ids[0], wire.WithConcern(machine.ConcernOne))
		return writeErr
	}); err != nil {
		t.Fatal(err)
	}
	acks := l.Acks()
	last := acks[len(acks)-1]
	if last.Concern != machine.ConcernOne || last.Outcome != machine.OutcomeApplied || last.Copies != 1 || last.RF != 2 {
		t.Fatalf("the concern-one write was recorded as %+v, want concern one applied/1 at RF 2", last)
	}
	if verdict := judge(t, l, c, harness.InvAckVocabularySound); !verdict.OK {
		t.Fatalf("a concern-one ack with the copy down was judged %+v", verdict)
	}
}

// TestAConcernOneAckIsNotAPromiseTheClientsOwnReadCanBreak: an applied ack with one copy at RF 2
// may be discarded by a failover, so reading older of one's own id afterwards is not a
// regression; an applied ack that reached the majority still is one.
// [BREAK: monotoneState.ack counts every applied ack, whatever its copies].
func TestAConcernOneAckIsNotAPromiseTheClientsOwnReadCanBreak(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	thin := &recordingTB{TB: t}
	l := harness.NewLedger(thin, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "one", Seq: 5, Outcome: machine.OutcomeApplied, Copies: 1, RF: 2, Concern: machine.ConcernOne})
	l.FeedObs(harness.Obs{Client: "ada", ID: "one", Writer: "ada", Seq: 3, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if verdict := judge(t, l, c, harness.InvReadsMonotone); len(thin.errors) != 0 || !verdict.OK {
		t.Fatalf("a read below a concern-one ack: online %v, verdict %+v, want no regression", thin.errors, verdict)
	}
	firm := &recordingTB{TB: t}
	l = harness.NewLedger(firm, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "two", Seq: 5, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedObs(harness.Obs{Client: "ada", ID: "two", Writer: "ada", Seq: 3, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if verdict := judge(t, l, c, harness.InvReadsMonotone); len(firm.errors) != 1 || verdict.OK {
		t.Fatalf("a read below a majority ack: online %v, verdict %+v, want a regression", firm.errors, verdict)
	}
}

// TestTheOfflineReplayJudgesAReadBeforeTheAckThatCameAfterIt: ack seq 3, read seq 3, ack seq 5,
// read seq 5 in that record order is clean. The read of seq 3 came before the ack of seq 5, so
// the offline replay must not apply the later ack to it.
// [BREAK: checkMonotone's sort comparator returns 0 for every pair].
func TestTheOfflineReplayJudgesAReadBeforeTheAckThatCameAfterIt(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	l.FeedAck(harness.Ack{Client: "ada", ID: "x", Seq: 3, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "ada", Seq: 3, Via: "n1", ServedBy: "n1", ViaRunning: true})
	l.FeedAck(harness.Ack{Client: "ada", ID: "x", Seq: 5, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	l.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "ada", Seq: 5, Via: "n1", ServedBy: "n1", ViaRunning: true})
	if verdict := judge(t, l, c, harness.InvReadsMonotone); !verdict.OK {
		t.Fatalf("a read recorded before a later ack was judged %+v", verdict)
	}
}

// TestADocumentNoAckNamesCountsAsLaterOnlyAboveItsWritersAcks: I1 accepts a document whose
// writer's seq is above every ack of the id (a write that landed unacknowledged after them) and
// rejects one below the highest ack (an older write beating an acknowledged one).
// [BREAK: reflectsOrFollows returns true for a document no ack names].
func TestADocumentNoAckNamesCountsAsLaterOnlyAboveItsWritersAcks(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	ctx := proofCtx(t)
	for _, doc := range []struct {
		id  string
		seq int64
	}{{"newer", 7}, {"older", 1}} {
		if _, err := c.Node("n1").Upsert(ctx, proofDB, ledgerBucket, bson.D{{Key: "_id_", Value: doc.id}, {Key: "name", Value: "ada"}, {Key: "seq", Value: doc.seq}}); err != nil {
			t.Fatalf("placing %s: %v", doc.id, err)
		}
	}
	newer := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	newer.FeedAck(harness.Ack{Client: "ada", ID: "newer", Seq: 2, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	newer.FeedAck(harness.Ack{Client: "ada", ID: "newer", Seq: 3, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	if verdict := judge(t, newer, c, harness.InvNoAckedWriteLost); !verdict.OK {
		t.Fatalf("a document above every ack of its writer was judged %+v", verdict)
	}
	older := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	older.FeedAck(harness.Ack{Client: "ada", ID: "older", Seq: 2, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	older.FeedAck(harness.Ack{Client: "ada", ID: "older", Seq: 3, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	if verdict := judge(t, older, c, harness.InvNoAckedWriteLost); verdict.OK || !strings.Contains(verdict.Detail, "older") {
		t.Fatalf("an unacknowledged document below its writer's acks was judged %+v, want a violation", verdict)
	}
}

// TestADocumentWithNoNameFieldIsReportedNotAPanic: the ledger writes name and seq, but a
// document a test placed by hand may lack name. A read records it with an empty Writer, and I1
// says the writer cannot be judged instead of panicking.
// [BREAK: readable reads the name with StringValue, which panics on an absent field].
func TestADocumentWithNoNameFieldIsReportedNotAPanic(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	ctx := proofCtx(t)
	if _, err := c.Node("n1").Upsert(ctx, proofDB, ledgerBucket, bson.D{{Key: "_id_", Value: "anon"}, {Key: "seq", Value: int64(4)}}); err != nil {
		t.Fatalf("placing the unnamed document: %v", err)
	}
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	if seq, err := l.Read(ctx, c, "n1", "ada", "anon"); err != nil || seq != 4 {
		t.Fatalf("reading the unnamed document gave seq %d, err %v", seq, err)
	}
	if got := l.Obs(); len(got) != 1 || got[0].Writer != "" {
		t.Fatalf("the unnamed document was recorded as %+v, want an empty Writer", got)
	}
	l.FeedAck(harness.Ack{Client: "ada", ID: "anon", Seq: 4, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
	if verdict := judge(t, l, c, harness.InvNoAckedWriteLost); verdict.OK || !strings.Contains(verdict.Detail, "no name field") {
		t.Fatalf("an unnamed document was judged %+v, want a violation saying it has no name field", verdict)
	}
}

// TestARefusalFromAStoppedInstanceIsNotARunningNodesRefusal is BUG-1044's acceptance test: a
// write parked in a restart hold on one node instance and refused after that instance was killed
// and replaced must not count as the running node's refusal. The ledger asked Running(), which
// lists names, so the late refusal of the stopped instance started or extended the row of the
// instance that replaced it. It runs without HOARDDB_HARNESS_FAULT.
func TestARefusalFromAStoppedInstanceIsNotARunningNodesRefusal(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{NoDetection: true})
	node, copyNode := "n3", "n2"
	// A restarted owner also refuses to vouch for the declarations it stores until it has proved
	// them current (BUG-1177), for the same bound as its pair holds. If the restarted node stored
	// this bucket's declaration, that refusal would come first and the pair's own barrier, which
	// this test needs a write parked in, would never be reached. So the bucket is one whose
	// declaration slot is owned by a node other than the restarted one, and the id is one whose
	// pair the restarted node owns.
	_, dbID := heldSlots(t, c, node, proofDB)
	parkBucket := ""
	for i := 0; parkBucket == ""; i++ {
		if i > 5000 {
			t.Fatalf("no bucket name places its declaration away from %s", node)
		}
		name := fmt.Sprintf("parkb%d", i)
		declSlot, err := wire.PlacementOf(proofDB, "_buckets", name)
		if err != nil {
			t.Fatal(err)
		}
		if declOwner, ok := c.Node(node).OwnerOfSlot(declSlot, dbID); ok && declOwner != node {
			parkBucket = name
		}
	}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if err := ledgerRetrySetup(c, func() error {
		_, createErr := leader.CreateBucket(proofCtx(t), proofDB, parkBucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "seq", Type: "int"})
		return createErr
	}); err != nil {
		t.Fatalf("creating bucket %s: %v", parkBucket, err)
	}
	c.AwaitConverged(10 * time.Second)
	id := ""
	for i := 0; id == ""; i++ {
		if i > 5000 {
			t.Fatalf("no id in %s is owned by %s with copy %s", parkBucket, node, copyNode)
		}
		cand := fmt.Sprintf("parked-%d", i)
		owner, copies, err := c.Node(node).Owner(proofCtx(t), proofDB, parkBucket, cand)
		if err != nil {
			t.Fatal(err)
		}
		if owner == node && len(copies) == 2 && copies[1] == copyNode {
			id = cand
		}
	}
	// A restarted member holds its pairs for its stop bound (step_down_ms + heartbeat_ms), so a
	// higher bound keeps the pair held long enough for the write below to park in it.
	if err := c.Node(c.AwaitLeader(10*time.Second)).SetSetting(proofCtx(t), "step_down_ms", 6000); err != nil {
		t.Fatalf("raising step_down_ms: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: parkBucket, ProbeID: id})

	// The first restart opens the restart hold on every pair the member owns, at their first use.
	c.Kill(node)
	c.Restart(node)

	// Wait until the pair's restart hold is the thing that refuses, not the boot replay in front
	// of it. Each refusal below is a real one of the running instance, and starts the row the
	// late refusal used to extend.
	var readErr error
	for deadline := time.Now().Add(4 * time.Second); ; {
		readCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		_, readErr = l.Read(readCtx, c, node, "ada", id)
		cancel()
		// The overdue answer, not the immediate Held one: the pair is in the Handoff's restart
		// barrier and the read parked in it, so a write through the same pair parks too.
		if readErr != nil && strings.Contains(readErr.Error(), "had not finished when this request's deadline passed") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the pair is not in its restart hold through %s after 4 s of reads: last answer %v", node, readErr)
		}
		// sleep-lint:allow poll the restarted node's own gate while its boot replay and restart hold open; the server exposes no signal for 'the pair is now held'
		time.Sleep(50 * time.Millisecond)
	}

	answered := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		_, err := l.Write(ctx, c, node, "ada", id)
		answered <- err
	}()
	// sleep-lint:allow the node exposes no signal for 'the write is parked'; the 6.1 s hold and the call's own 10 s budget leave this as the gap between parking and the kill
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-answered:
		t.Fatalf("the write returned (%v) before the instance serving it was replaced, want it parked in the hold", err)
	default:
	}
	// Kill and restart the instance the write is parked on: its answer comes from the old
	// object, refused when the parked call's budget runs out after the name is running again.
	c.Kill(node)
	c.Restart(node)
	select {
	case err := <-answered:
		if err == nil {
			t.Fatalf("the parked write was acknowledged after the instance serving it was killed, want a refusal")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the parked write never returned")
	}
	var late *harness.Obs
	for _, o := range l.Obs() {
		if o.ID == id && o.Seq == -1 {
			o := o
			late = &o
		}
	}
	if late == nil {
		t.Fatalf("the parked write's refusal was not recorded: %+v", l.Obs())
	}
	if late.ViaRunning {
		t.Errorf("the refusal handed back by the stopped instance is recorded as a running node's (via %s at %s): no client of a stopped process receives that answer", late.Via, late.At)
	}
	if verdict := verdictNamed(t, l.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, MaxRefusedFor: 500 * time.Millisecond}), harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("the late refusal of a stopped instance was judged a running node's: %+v", verdict)
	}
}

// TestARowOfRefusalsDoesNotSpanTheTimeANodeWasOutOfService: a refusal before a node is killed
// and one after it is back are not one stretch of a running node refusing, however long it was
// away, because no request reached it meanwhile. The same two refusals with no stop between
// them are one row.
func TestARowOfRefusalsDoesNotSpanTheTimeANodeWasOutOfService(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	began := time.Unix(1_800_000_000, 0)
	refusedAt := func(after time.Duration) harness.Obs {
		return harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n3", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: began.Add(after)}
	}
	away := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	away.FeedObs(refusedAt(0))
	away.FaultStopping("kill n3", "n3")
	away.Fault("restart n3")
	away.FeedObs(refusedAt(9 * time.Second))
	if verdict := judge(t, away, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("a refusal before a kill and one 9 s later, after the restart, were judged %+v, want OK", verdict)
	}
	running := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	running.FeedObs(refusedAt(0))
	running.Fault("partition n3")
	running.FeedObs(refusedAt(9 * time.Second))
	if verdict := judge(t, running, c, harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("two refusals 9 s apart from a node that kept running were judged %+v, want a violation", verdict)
	}
}

// TestARowOfRefusalsIsNotCountedWhileTheNodesDiskIsFailed: a node whose disk the schedule failed
// refuses every write until the fault is lifted, which is the fault working, not a node refusing
// forever (BUG-0998, seed 33106634). Its refusals inside the fault start no row,
// and a row starts afresh once the disk is back. A healthy node refusing as long still fails.
func TestARowOfRefusalsIsNotCountedWhileTheNodesDiskIsFailed(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	began := time.Unix(1_800_000_000, 0)
	refusedAt := func(via string, after time.Duration) harness.Obs {
		return harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: via, Code: cluster.CodeUnavailable, ViaRunning: true, At: began.Add(after)}
	}
	failed := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	failed.FeedObs(refusedAt("n1", 0))
	failed.DiskFailed("fail-disk n1", "n1")
	for ms := 0; ms <= 6000; ms += 500 {
		failed.FeedObs(refusedAt("n1", 100*time.Millisecond+time.Duration(ms)*time.Millisecond))
	}
	failed.DiskRestored("undo fail-disk n1", "n1")
	failed.FeedObs(refusedAt("n1", 7*time.Second))
	failed.FeedObs(refusedAt("n1", 8*time.Second))
	if verdict := judge(t, failed, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("refusals for 6 s from a node whose disk was failed, then 1 s after it was restored, were judged %+v, want OK", verdict)
	}
	healthy := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	healthy.DiskFailed("fail-disk n2", "n2")
	for ms := 0; ms <= 6000; ms += 500 {
		healthy.FeedObs(refusedAt("n1", time.Duration(ms)*time.Millisecond))
	}
	if verdict := judge(t, healthy, c, harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("a healthy n1 refusing for 6 s while n2's disk was failed was judged %+v, want a violation", verdict)
	}
	after := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	after.DiskFailed("fail-disk n1", "n1")
	after.DiskRestored("undo fail-disk n1", "n1")
	for ms := 0; ms <= 6000; ms += 500 {
		after.FeedObs(refusedAt("n1", time.Duration(ms)*time.Millisecond))
	}
	if verdict := judge(t, after, c, harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("n1 refusing for 6 s after its disk was restored was judged %+v, want a violation", verdict)
	}
}

// TestStaleEpochIsANamedRefusalButNotForever: STALE_EPOCH is the client face of the fence, so
// a running node answering it while a membership change commits is judged clean; a run of it
// longer than the bound is still "refusing forever". [BREAK: namedRefusals lacks
// cluster.CodeStaleEpoch].
func TestStaleEpochIsANamedRefusalButNotForever(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	brief := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	for range 2 {
		brief.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n3", Code: cluster.CodeStaleEpoch, ViaRunning: true})
	}
	brief.FeedObs(harness.Obs{Client: "ada", ID: "x", Writer: "ada", Seq: 1, Via: "n3", ServedBy: "n3", ViaRunning: true})
	if verdict := judge(t, brief, c, harness.InvRefusalsAreNamed); !verdict.OK {
		t.Fatalf("a short run of STALE_EPOCH was judged %+v, want OK", verdict)
	}
	endless := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	began := time.Unix(1_800_000_000, 0)
	for i := range 4 {
		endless.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n3", Code: cluster.CodeStaleEpoch, ViaRunning: true, At: began.Add(time.Duration(i) * 100 * time.Millisecond)})
	}
	if verdict := verdictNamed(t, endless.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, MaxRefusedFor: 250 * time.Millisecond}), harness.InvRefusalsAreNamed); verdict.OK {
		t.Fatalf("STALE_EPOCH answers in a row for 300 ms with a bound of 250 ms were judged %+v", verdict)
	}
}

// TestAnAnswerThatServedEndsARunOfRefusals: I5's "in a row" is ended by any answer that shows the
// entry node served, not only by a read that found its document. DOCUMENT_EXISTS is the owner
// reading the pair under a valid lease and saying the insert's id is taken, and an applied
// acknowledgement is a write that was ordered. The seeded schedules insert into twelve ids, so
// after the first writes seven requests in ten are answered DOCUMENT_EXISTS; counted as
// refusals they joined the refusals of separate faults, seconds apart, into one run (BUG-0998).
// An unknown outcome proves nothing was served, so it ends no run.
func TestAnAnswerThatServedEndsARunOfRefusals(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	began := time.Unix(1_800_000_000, 0)
	lapsedAt := func(ms int) harness.Obs {
		return harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: began.Add(time.Duration(ms) * time.Millisecond)}
	}
	for _, row := range []struct {
		name    string
		between func(l *harness.Ledger)
		wantOK  bool
	}{
		{"DOCUMENT_EXISTS", func(l *harness.Ledger) {
			l.FeedObs(harness.Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeDocumentExists, ViaRunning: true})
		}, true},
		{"an applied write", func(l *harness.Ledger) {
			l.FeedAck(harness.Ack{Client: "ada", ID: "x", Seq: 1, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, Via: "n1", ServedBy: "n1"})
		}, true},
		{"an applied write through another node", func(l *harness.Ledger) {
			l.FeedAck(harness.Ack{Client: "ada", ID: "x", Seq: 1, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2, Via: "n2", ServedBy: "n2"})
		}, false},
		{"an unknown outcome", func(l *harness.Ledger) {
			l.FeedAck(harness.Ack{Client: "ada", ID: "x", Seq: 1, Outcome: machine.OutcomeUnknown, Copies: 1, RF: 2, Via: "n1", ServedBy: "n1"})
		}, false},
	} {
		l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
		l.FeedObs(lapsedAt(0))
		l.FeedObs(lapsedAt(100))
		row.between(l)
		l.FeedObs(lapsedAt(200))
		l.FeedObs(lapsedAt(300))
		verdict := verdictNamed(t, l.Check(proofCtx(t), c, harness.CheckOptions{Settle: 50 * time.Millisecond, MaxRefusedFor: 250 * time.Millisecond}), harness.InvRefusalsAreNamed)
		if verdict.OK != row.wantOK {
			t.Errorf("refusals at 0 and 100 ms, %s, refusals at 200 and 300 ms through n1 with a bound of 250 ms were judged %+v, want OK %v", row.name, verdict, row.wantOK)
		}
	}
}

// TestADeclaredLostIdIsNotARegression: I2 honours the same declared loss set I1 does. An id the
// row declared lost (its latest ack was discarded by a failover) may read older or NOT_FOUND
// afterwards; the same reads of an id not declared are still a regression.
// [BREAK: checkMonotone ignores its lost set].
func TestADeclaredLostIdIsNotARegression(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{})
	feed := func(l *harness.Ledger) {
		l.FeedAck(harness.Ack{Client: "ada", ID: "gone", Seq: 5, Outcome: machine.OutcomeApplied, Copies: 2, RF: 2})
		l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Writer: "ada", Seq: 5, Via: "n1", ServedBy: "n1", ViaRunning: true})
		l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Writer: "ada", Seq: 3, Via: "n2", ServedBy: "n2", ViaRunning: true})
		l.FeedObs(harness.Obs{Client: "ada", ID: "gone", Code: cluster.CodeNotFound, Seq: -1, Via: "n2", ViaRunning: true})
	}
	opts := harness.CheckOptions{Settle: 50 * time.Millisecond, Lost: map[string]string{"gone": "owner killed with one copy"}}
	declared := harness.NewLedger(&recordingTB{TB: t}, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	feed(declared)
	if verdict := verdictNamed(t, declared.Check(proofCtx(t), c, opts), harness.InvReadsMonotone); !verdict.OK {
		t.Fatalf("reads of a declared-lost id were judged %+v, want OK", verdict)
	}
	undeclared := harness.NewLedger(&recordingTB{TB: t}, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket})
	feed(undeclared)
	opts.Lost = map[string]string{"other": "unrelated"}
	if verdict := verdictNamed(t, undeclared.Check(proofCtx(t), c, opts), harness.InvReadsMonotone); verdict.OK {
		t.Fatalf("the same reads of an undeclared id were judged %+v, want a regression", verdict)
	}
}
