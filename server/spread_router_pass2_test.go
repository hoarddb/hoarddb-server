package server

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 2's second pass (spread MVP note rev 2.1): the doors re-check, inside
// the fence, that a write which passed the router's check as a whole bucket
// did not meet a spread template, and a router that has not taken its template
// over never answers a write from a born set that may lag. Adopted from the
// independent verifier's probes.

// TestDropRecreateSpreadAtTheOneMemberDoor is the same race at the
// one-member door (Server.dispatchInFence): the router's check runs before the
// fence, so the fence re-checks.
func TestDropRecreateSpreadAtTheOneMemberDoor(t *testing.T) {
	s := newTestServer(t)
	handler := NewHandler(s)
	send := func(op transport.Opcode, request any) *transport.Frame {
		t.Helper()
		reply, err := handler(context.Background(), transport.NewFrame(op, spreadMarshal(t, request)))
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	send(transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	if reply := send(transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "User", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "whole"}}); reply.Opcode == transport.OpError {
		t.Fatalf("create: %s", refusalText(t, reply))
	}
	held, release := make(chan struct{}), make(chan struct{})
	hook := func(frame *transport.Frame) {
		if frame.Opcode == transport.OpPut {
			close(held)
			<-release
		}
	}
	beforeOneMemberFenceHook.Store(&hook)
	t.Cleanup(func() { beforeOneMemberFenceHook.Store(nil) })
	answered := make(chan *transport.Frame, 1)
	go func() {
		reply, err := handler(context.Background(), transport.NewFrame(transport.OpPut,
			spreadMarshal(t, InsertRequest{Database: "app", Bucket: "User", Key: "victim", Data: map[string]interface{}{"N": 1}})))
		if err != nil {
			reply = errorFrame(transport.NewFrame(transport.OpPut, nil), err)
		}
		answered <- reply
	}()
	<-held
	beforeOneMemberFenceHook.Store(nil)
	send(transport.OpDeleteBucket, DeleteBucketRequest{Database: "app", Name: "User"})
	if reply := send(transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "User", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "spread"}}); reply.Opcode == transport.OpError {
		t.Fatalf("re-create: %s", refusalText(t, reply))
	}
	close(release)
	var reply *transport.Frame
	select {
	case reply = <-answered:
	case <-time.After(30 * time.Second):
		t.Fatal("the write was never answered")
	}
	if reply.Opcode != transport.OpError || errorCodeOf(t, reply) != transport.ErrUnavailable {
		t.Errorf("the write that met a spread template at its fence answered %s %q", reply.Opcode, reply.Payload)
	}
	if inTemplate, err := s.Find(FindRequest{Database: "app", Bucket: "User", Key: "victim"}); err != nil || inTemplate.Found {
		t.Fatalf("a client document was stored in the spread template's store: %+v, %v", inTemplate, err)
	}
}

// TestLostPartRefusesKeyedOps is B9 for keyed operations: a part the born set
// records created that is no longer held refuses a read and a write, and the
// router never creates it again (B4.3). On a node with no cluster the text
// names this node's data, not a node to bring back.
func TestLostPartRefusesKeyedOps(t *testing.T) {
	n := newSpreadNode(t, nil)
	if reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: "lost", Data: map[string]interface{}{"N": 1}}); reply.Opcode == transport.OpError {
		t.Fatal(refusalText(t, reply))
	}
	p := spreadPartOf(t, "lost")
	drop := transport.NewFrame(transport.OpDeleteBucket, spreadMarshal(t, DeleteBucketRequest{Database: "app", Name: partName("User", p)}))
	if reply, err := n.s.fencedDispatch(context.Background(), drop); err != nil || reply.Opcode == transport.OpError {
		t.Fatalf("dropping the part past the router: %v %q", err, reply.Payload)
	}
	sibling := keysInPart(t, "lostsib", p, 1)[0]
	for label, reply := range map[string]*transport.Frame{
		"get": n.send(transport.OpGet, FindRequest{Database: "app", Bucket: "User", Key: "lost"}),
		"put": n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: sibling, Data: map[string]interface{}{"N": 1}}),
	} {
		text := refusalTextOrEmpty(t, reply)
		if reply.Opcode != transport.OpError || errorCodeOf(t, reply) != transport.ErrUnavailable || !strings.Contains(text, "not held") ||
			strings.Contains(text, "Bring this node back") || strings.Contains(string(reply.Payload), unitSeparator) {
			t.Errorf("a %s in a lost part answered %s %q", label, reply.Opcode, text)
		}
	}
	if n.s.bucketStoreOpen("app", partName("User", p)) {
		t.Error("the lost part was created again")
	}
}

// TestUnbornAnswersMatchAWholeBucketsMiss: every keyed verb's answer for a key
// in an unborn part is the answer a whole bucket gives for a missing key,
// names aside.
func TestUnbornAnswersMatchAWholeBucketsMiss(t *testing.T) {
	stores := []interface{}{map[string]interface{}{"name": "Purchases", "engine": "fifoStore"}}
	n := newSpreadNode(t, map[string]interface{}{"stores": stores})
	if whole := n.send(transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "Whole", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "whole", "stores": stores}}); whole.Opcode == transport.OpError {
		t.Fatalf("create whole: %s", refusalText(t, whole))
	}
	if reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: "anchor", Data: map[string]interface{}{"N": 1}}); reply.Opcode == transport.OpError {
		t.Fatal(refusalText(t, reply))
	}
	key := keyOutsideParts(t, "missing", map[int]bool{spreadPartOf(t, "anchor"): true})
	field := func(bucket string) any {
		return FieldRequest{Database: "app", Bucket: bucket, Key: key, Field: "Purchases", Data: map[string]interface{}{"x": 1}}
	}
	verbs := []struct {
		op      transport.Opcode
		request func(bucket string) any
	}{
		{transport.OpGet, func(b string) any { return FindRequest{Database: "app", Bucket: b, Key: key} }},
		{transport.OpExists, func(b string) any { return FindRequest{Database: "app", Bucket: b, Key: key} }},
		{transport.OpConsistentGet, func(b string) any { return FindRequest{Database: "app", Bucket: b, Key: key} }},
		{transport.OpDelete, func(b string) any { return DeleteRequest{Database: "app", Bucket: b, Key: key} }},
		{transport.OpUpdate, func(b string) any {
			return UpdateRequest{Database: "app", Bucket: b, Key: key, Set: map[string]interface{}{"N": 2}}
		}},
		{transport.OpFieldPush, field}, {transport.OpFieldPop, field}, {transport.OpFieldPut, field}, {transport.OpFieldDelete, field},
		{transport.OpFieldGet, field}, {transport.OpFieldPeek, field}, {transport.OpFieldLen, field}, {transport.OpFieldList, field},
		{transport.OpFieldPut, func(b string) any {
			return FieldRequest{Database: "app", Bucket: b, Key: key, Field: "Purchases", Element: "e1", Data: map[string]interface{}{"x": 1}}
		}},
		{transport.OpFieldPush, func(b string) any {
			return FieldRequest{Database: "app", Bucket: b, Key: key, Field: "Nope", Data: map[string]interface{}{"x": 1}}
		}},
	}
	for _, verb := range verbs {
		spread, whole := n.send(verb.op, verb.request("User")), n.send(verb.op, verb.request("Whole"))
		got := strings.ReplaceAll(fmt.Sprintf("%s %s", spread.Opcode, bson.Raw(spread.Payload)), "User", "B")
		want := strings.ReplaceAll(fmt.Sprintf("%s %s", whole.Opcode, bson.Raw(whole.Payload)), "Whole", "B")
		if got != want {
			t.Errorf("%s of a missing key:\n spread %s\n whole  %s", verb.op, got, want)
		}
	}
}

// TestBulkWritesWithRepeatsMatchAWholeBucket: a bulk write answers as a whole
// bucket does, ids, count and per-position results, across parts and within
// one: a repeat's "replaced by" names its request position, not its position
// in the part's share.
func TestBulkWritesWithRepeatsMatchAWholeBucket(t *testing.T) {
	n := newSpreadNode(t, nil)
	if whole := n.send(transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "Whole", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "whole"}}); whole.Opcode == transport.OpError {
		t.Fatal(refusalText(t, whole))
	}
	a := "rep-a"
	b := keyOutsideParts(t, "rep-b", map[int]bool{spreadPartOf(t, a): true})
	c := keysInPart(t, "rep-c", spreadPartOf(t, a), 1)[0]
	cases := map[string][]map[string]interface{}{
		"across parts": {{"_id_": a, "N": 1}, {"_id_": b, "N": 2}, {"_id_": a, "N": 3}},
		"one part":     {{"_id_": c, "N": 1}, {"_id_": a, "N": 2}, {"_id_": c, "N": 3}, {"_id_": b, "N": 4}},
	}
	names := make([]string, 0, len(cases))
	for name := range cases {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, op := range []transport.Opcode{transport.OpBatchUpsert, transport.OpBatchPut} {
		for _, name := range names {
			spread := n.send(op, BatchInsertRequest{Database: "app", Bucket: "User", Data: cases[name]})
			whole := n.send(op, BatchInsertRequest{Database: "app", Bucket: "Whole", Data: cases[name]})
			if spread.Opcode != whole.Opcode {
				t.Errorf("%s %s: spread answered %s, whole %s", op, name, spread.Opcode, whole.Opcode)
				continue
			}
			var spreadAnswer, wholeAnswer BatchInsertResponse
			if err := bson.Unmarshal(spread.Payload, &spreadAnswer); err != nil {
				t.Fatal(err)
			}
			if err := bson.Unmarshal(whole.Payload, &wholeAnswer); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(spreadAnswer.IDs, spreadAnswer.Count, spreadAnswer.Results) != fmt.Sprint(wholeAnswer.IDs, wholeAnswer.Count, wholeAnswer.Results) {
				t.Errorf("%s %s:\n spread %v %d %v\n whole  %v %d %v", op, name, spreadAnswer.IDs, spreadAnswer.Count, spreadAnswer.Results,
					wholeAnswer.IDs, wholeAnswer.Count, wholeAnswer.Results)
			}
		}
	}
}
