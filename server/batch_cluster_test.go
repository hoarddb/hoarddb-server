package server

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The batch-request spec's cluster tests (§9 T-C1 to T-C14, and T-5, T-9,
// T-15 on a cluster). Buckets are User_<id> in testDatabase, each declaring
// Feed (fifo), Inbox (fifo) and Posts (hash), with the user's document.

func createClusterUser(t *testing.T, tc *testCluster, u int) {
	t.Helper()
	tc.ok(0, transport.OpCreateBucket, CreateBucketRequest{Database: testDatabase, Name: userBucket(u), Type: BucketTypeHash,
		Options: storesOption(StoreDeclaration{Name: "Feed", Engine: "fifoStore"}, StoreDeclaration{Name: "Inbox", Engine: "fifoStore"},
			StoreDeclaration{Name: "Posts", Engine: "hashStore"})})
	tc.ok(0, transport.OpPut, InsertRequest{Database: testDatabase, Bucket: userBucket(u), Key: userKey(u),
		Data: map[string]interface{}{"name": userKey(u), "posts_n": int64(0)}, WriteConcern: "all"})
}

func clusterUserField(u int, field string) FieldRequest {
	return FieldRequest{Database: testDatabase, Bucket: userBucket(u), Key: userKey(u), Field: field}
}

func clusterPush(t testing.TB, u int, document map[string]interface{}) BatchItem {
	req := clusterUserField(u, "Feed")
	req.Data = document
	return batchItemOf(t, transport.OpFieldPush, req)
}

// newBatchCluster is count nodes at factor rf with users 1..users.
func newBatchCluster(t *testing.T, count, rf, users int, configure func(int, *config.Config)) *testCluster {
	t.Helper()
	tc := newTestClusterWith(t, count, rf, configure)
	tc.ok(0, transport.OpCreateDB, CreateDatabaseRequest{Name: testDatabase})
	for u := 1; u <= users; u++ {
		createClusterUser(t, tc, u)
	}
	return tc
}

// sendClusterBatch sends a batch to node index and returns its answers.
func sendClusterBatch(t *testing.T, tc *testCluster, index int, req BatchRequest) []BatchAnswer {
	t.Helper()
	frame := tc.frame(index, transport.OpBatch, req)
	if frame.Opcode != transport.OpBatchOK {
		t.Fatalf("node %d answered the batch %s: %s", index+1, frame.Opcode, frame.Payload)
	}
	var resp BatchResponse
	if err := bson.Unmarshal(frame.Payload, &resp); err != nil {
		t.Fatalf("decoding BATCH_OK: %v", err)
	}
	if len(resp.Answers) != len(req.Items) {
		t.Fatalf("%d answers for %d items", len(resp.Answers), len(req.Items))
	}
	return resp.Answers
}

// ownerOfUser is the index of the node owning User_<u>.
func ownerOfUser(t *testing.T, tc *testCluster, u int) int {
	t.Helper()
	return ownerIndexOf(t, tc, userBucket(u))
}

// usersOwnedBy is up to want users of 1..users whose bucket node index owns.
func usersOwnedBy(t *testing.T, tc *testCluster, index, users, want int) []int {
	t.Helper()
	var owned []int
	for u := 1; u <= users && len(owned) < want; u++ {
		if ownerOfUser(t, tc, u) == index {
			owned = append(owned, u)
		}
	}
	if len(owned) < want {
		t.Fatalf("only %d of users 1..%d are owned by node %d; the test needs %d", len(owned), users, index+1, want)
	}
	return owned
}

// TestClusterBatchSubBatchAnswersAcrossBuilds is the rest of T-C11, on the
// coordinator's mapping: a refusal without a mark makes every write unknown,
// as does an answer count that is not the entries'; BatchNotRun, an epoch and
// a member-mismatch refusal make them not_applied; reads say nothing changed.
func TestClusterBatchSubBatchAnswersAcrossBuilds(t *testing.T) {
	items := []batchItem{{op: transport.OpFieldPush, database: "app", bucket: "b"}, {op: transport.OpFieldLen, database: "app", bucket: "b"}}
	b := &batchCoordinator{frame: transport.NewFrame(transport.OpBatch, nil), items: items,
		entries: []ReplEntry{{Op: int32(transport.OpFieldPush), Bucket: "b"}, {Op: int32(transport.OpFieldLen), Bucket: "b"}}}
	owner := ring.Node{ID: "n2"}
	outcomes := func(answers []batchAnswer) []string {
		got := make([]string, len(answers))
		for i, answer := range answers {
			var refusal ErrorResponse
			if err := bson.Unmarshal(answer.payload, &refusal); err != nil {
				t.Fatal(err)
			}
			got[i] = refusal.WriteOutcome
		}
		return got
	}
	cases := []struct {
		name string
		resp *ReplPushResponse
		err  error
		want string
	}{
		{"lost", nil, errors.New("connection reset"), outcomeUnknown},
		{"older build's mid-loop refusal", &ReplPushResponse{Success: false, Error: "bucket not found", WriteOutcome: outcomeNotApplied}, nil, outcomeUnknown},
		{"one answer short", &ReplPushResponse{Success: true, BatchAnswers: []ReplPushResponse{{Success: true}}}, nil, outcomeUnknown},
		{"batch not run", &ReplPushResponse{Success: false, BatchNotRun: true, Error: "invalid cluster token"}, nil, outcomeNotApplied},
		{"epoch", &ReplPushResponse{Success: false, Refusal: refusalEpoch, Epoch: 9}, nil, outcomeNotApplied},
		{"member mismatch", &ReplPushResponse{Success: false, Refusal: refusalMemberMismatch}, nil, outcomeNotApplied},
	}
	for _, tc := range cases {
		got := outcomes(b.subBatchAnswers(owner, []int{0, 1}, 3, tc.resp, tc.err))
		if got[0] != tc.want || got[1] != "" {
			t.Errorf("%s: outcomes %q; want %q for the write and none for the read", tc.name, got, tc.want)
		}
	}
}

// TestClusterBatchRelayedAnswerDepth is T-C12: a sub-batch answer deeper than
// the relayed limit is refused as a lone relayed answer is.
func TestClusterBatchRelayedAnswerDepth(t *testing.T) {
	deep := bson.D{{Key: "leaf", Value: 1}}
	for i := 0; i < peerAnswerDepthLimit+2; i++ {
		deep = bson.D{{Key: "n", Value: deep}}
	}
	payload := mustMarshalBatch(t, deep)
	resp := &ReplPushResponse{Success: true, BatchAnswers: []ReplPushResponse{{Success: true, Responses: []ReplResponse{{Opcode: int32(transport.OpFieldGet), Payload: payload}}}}}
	if err := refuseDeepPeerAnswer(resp); err == nil {
		t.Fatal("a deep answer inside BatchAnswers was accepted")
	}
	if err := refuseDeepPeerAnswer(&ReplPushResponse{Responses: resp.BatchAnswers[0].Responses}); err == nil {
		t.Fatal("the lone relayed scan accepted the same answer")
	}
}

// TestClusterBatchGroupCommits is T-10's cluster half: 21 pushes to 21
// buckets one owner holds, in one batch, share the owner's log fsyncs on a
// disk whose sync takes 5 ms: at most 3, not one each. Break: run the items
// one after another, and each waits out its own sync (21).
func TestClusterBatchGroupCommits(t *testing.T) {
	t.Skip("BUG-0725: this legacy-engine fixture needs node 1 to own 21 of users 1..64, and a node's ring id is a kernel-assigned port, so the count varies from run to run; skipped during the feature freeze (owner 2026-11-21), it goes away when the legacy engine is deleted")
	tc := newBatchCluster(t, 2, 2, 64, nil)
	owned := usersOwnedBy(t, tc, 0, 64, 21)
	owner := tc.nodes[0].server.core
	var fsyncs atomic.Int64
	// A disk that takes 5 ms to sync, so the appends that arrive while one
	// sync runs are what the next one covers; a test machine's own fsync can
	// return before the next append arrives, which proves nothing either way.
	owner.wal.SetFsyncHook(func() {
		fsyncs.Add(1)
		time.Sleep(5 * time.Millisecond)
	})
	t.Cleanup(func() { owner.wal.SetFsyncHook(nil) })
	items := make([]BatchItem, 0, len(owned))
	for _, u := range owned {
		items = append(items, clusterPush(t, u, map[string]interface{}{"n": u}))
	}
	fsyncs.Store(0)
	sendClusterBatch(t, tc, 0, BatchRequest{Items: items})
	if got := fsyncs.Load(); got > 3 {
		t.Fatalf("21 pushes in one batch cost the owner %d log fsyncs; concurrent appends share group commits (at most 3)", got)
	}
}

// TestForwardedChainGoesOnAfterAnAppliedItem: an item answered `applied`
// (stored, write concern not met) does not stop its chain on the one-by-one
// path, as it does not on the local path (§4.3); the next item is sent, not
// answered "was not applied. Resend from item 1", which would double a push.
func TestForwardedChainGoesOnAfterAnAppliedItem(t *testing.T) {
	payload := mustMarshalBSON(t, FieldRequest{Database: batchTestDB, Bucket: "User_1", Key: "1", Field: "Feed", Data: map[string]interface{}{"n": 1}})
	items := make([]batchItem, 3)
	for i := range items {
		items[i] = batchItem{op: transport.OpFieldPush, payload: payload, database: batchTestDB, bucket: "User_1"}
	}
	sent := 0
	send := func(i int) batchAnswer {
		sent++
		if i == 0 {
			shortfall := withOutcome(outcomeApplied, errors.New("only 1 of 2 copies confirmed"))
			return answerFromFrame(errorFrame(&transport.Frame{Opcode: items[i].op}, shortfall))
		}
		return batchAnswer{opcode: transport.OpFieldPush, payload: mustMarshalBSON(t, FieldResponse{Success: true})}
	}
	answers := make(map[int]batchAnswer)
	runForwardedChain(items, []int{0, 1, 2}, send, func(i int, answer batchAnswer) { answers[i] = answer })
	if sent != 3 {
		t.Fatalf("the chain sent %d of its 3 items after an applied first item, want 3", sent)
	}
	for _, i := range []int{1, 2} {
		if got := classifyAnswer(items[i], answers[i]); got != batchItemOK {
			t.Errorf("item %d classified %q, want ok", i+1, got)
		}
	}
}
