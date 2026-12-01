package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// peekEngine is a bucket type that has a pop order, with the numbers its pop
// takes first out of a bucket pushed 1..5 (the heap with priorities 10..50 in
// that order, so the highest priority is the last pushed).
type peekEngine struct {
	bucketType BucketType
	popOrder   []int
}

var peekEngines = []peekEngine{
	{BucketTypeFIFO, []int{1, 2, 3, 4, 5}},
	{BucketTypeLIFO, []int{5, 4, 3, 2, 1}},
	{BucketTypeHeap, []int{5, 4, 3, 2, 1}},
}

// pushPeekEntries pushes {n: 1..count} into a bucket, heap entries at priority
// 10*n.
func pushPeekEntries(t testing.TB, s *Server, bucket string, count int, pad string) {
	t.Helper()
	for n := 1; n <= count; n++ {
		resp, err := s.Push(PushRequest{Database: "app", Bucket: bucket, Priority: int64(10 * n),
			Data: map[string]interface{}{"n": int32(n), "pad": pad}})
		if err != nil || !resp.Success {
			t.Fatalf("pushing %d into %s: %+v, %v", n, bucket, resp, err)
		}
	}
}

func peekedNumbers(t testing.TB, items []bson.Raw) []int {
	t.Helper()
	numbers := make([]int, 0, len(items))
	for _, item := range items {
		n, ok := item.Lookup("n").AsInt64OK()
		if !ok {
			t.Fatalf("peeked item %v has no integer n", item)
		}
		numbers = append(numbers, int(n))
	}
	return numbers
}

// TestPeekWithNoLimitAnswersAOneItemList: no limit, limit 0 and limit 1 are
// the one request, and answer a list of the one entry pop would take.
func TestPeekWithNoLimitAnswersAOneItemList(t *testing.T) {
	for _, engine := range peekEngines {
		t.Run(string(engine.bucketType), func(t *testing.T) {
			s := newTestServer(t)
			createTestBucket(t, s, "app", "q", engine.bucketType)
			pushPeekEntries(t, s, "q", 5, "")
			for _, limit := range []int{0, 1} {
				resp, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: limit})
				if err != nil || !resp.Found {
					t.Fatalf("peek limit %d: %+v, %v", limit, resp, err)
				}
				if got := peekedNumbers(t, resp.Items); !reflect.DeepEqual(got, engine.popOrder[:1]) {
					t.Fatalf("peek limit %d = %v, want %v: the one entry pop takes", limit, got, engine.popOrder[:1])
				}
			}
		})
	}
}

// TestPeekLimitAboveCapRefused: the server owns the cap of 1000 and its text,
// and the bucket-level text names only the verbs a bucket queue has.
func TestPeekLimitAboveCapRefused(t *testing.T) {
	for _, engine := range peekEngines {
		t.Run("bucket/"+string(engine.bucketType), func(t *testing.T) {
			s := newTestServer(t)
			createTestBucket(t, s, "app", "q", engine.bucketType)
			pushPeekEntries(t, s, "q", 3, "")
			resp, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: 1001})
			if !errors.Is(err, ErrPeekLimit) || resp != nil {
				t.Fatalf("limit 1001 = %+v, %v; want a refusal", resp, err)
			}
			if !strings.Contains(err.Error(), "1000") || !strings.Contains(err.Error(), "pop()") {
				t.Fatalf("the refusal does not name the cap and the verb that reads more: %v", err)
			}
			if engine.bucketType != BucketTypeFIFO && strings.Contains(err.Error(), "find()") {
				t.Fatalf("a %s's storage order is not its pop order, so the refusal must not point at find(): %v", engine.bucketType, err)
			}
			if resp, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: 1000}); err != nil || len(resp.Items) != 3 {
				t.Fatalf("limit 1000 = %+v, %v; want the 3 entries there are", resp, err)
			}
		})
	}
	t.Run("field", fieldPeekCapRefused)
}

func TestPeekNegativeLimitRefusedByServer(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "q", BucketTypeFIFO)
	pushPeekEntries(t, s, "q", 3, "")
	resp, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: -1})
	if !errors.Is(err, ErrPeekLimit) || resp != nil {
		t.Fatalf("limit -1 = %+v, %v; want a refusal", resp, err)
	}
	t.Run("field", fieldPeekNegativeRefused)
}

// peekCeilingServer is a TCP server whose result ceiling is 1 MiB, so entries
// of a few hundred KiB cross it.
func peekCeilingServer(t *testing.T) (*Service, *pipelinedClient) {
	t.Helper()
	qs, addr := newTCPEnabledServer(t, func(cfg *config.Config) { setQueryCeiling(cfg, 1<<20) })
	return qs, dialPipelined(t, addr)
}

// TestPeekOnHashBTreeBlobRefuses: a bucket type with no pop order answers
// found false and says why and which verbs work, with a limit and without.
func TestPeekOnHashBTreeBlobRefuses(t *testing.T) {
	cases := []struct {
		bucketType BucketType
		wantVerbs  []string
	}{
		{BucketTypeHash, []string{`get("<key>")`, "find()"}},
		{BucketTypeBTree, []string{`get("<key>")`, "find()"}},
		{BucketTypeBlob, []string{`get("<key>")`, `info("<key>")`}},
	}
	for _, tc := range cases {
		for _, limit := range []int{0, 2} {
			t.Run(fmt.Sprintf("bucket/%s/limit=%d", tc.bucketType, limit), func(t *testing.T) {
				s := newTestServer(t)
				createTestBucket(t, s, "app", "b", tc.bucketType)
				_, err := s.Peek(PeekRequest{Database: "app", Bucket: "b", Limit: limit})
				requireWrongTypeRefusal(t, err, append([]string{"peek is not defined for " + string(tc.bucketType) + " buckets", "no order"}, tc.wantVerbs...)...)
			})
		}
	}
	t.Run("field", fieldPeekOnHashBlobRefuses)
}

// TestPeekBudgetChargesCoverEncodedResponse: what the peek's budget holds is
// at least the element bytes of the response it encodes, so the ceiling
// bounds the frame (TestBudgetChargesEqualEncodedSize's method).
func TestPeekBudgetChargesCoverEncodedResponse(t *testing.T) {
	for _, engine := range peekEngines {
		t.Run(string(engine.bucketType), func(t *testing.T) {
			s := newTestServer(t)
			createTestBucket(t, s, "app", "q", engine.bucketType)
			pushPeekEntries(t, s, "q", 5, strings.Repeat("p", 37))
			lastReport := recordBudgets(t)
			resp, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: 5})
			if err != nil {
				t.Fatalf("peek: %v", err)
			}
			report := lastReport(queryMethodPeek)
			if want := encodedElementBytes(t, resp, "items"); report.retained < want {
				t.Fatalf("the budget holds %d bytes for items that encode to %d: the ceiling does not bound the frame", report.retained, want)
			}
		})
	}
}

// TestPeekReportsToTheBudgetHook: each peek reports its budget once, as every
// other budgeted query does, so queryBudgetHook sees it.
func TestPeekReportsToTheBudgetHook(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "q", BucketTypeFIFO)
	pushPeekEntries(t, s, "q", 3, "")
	lastReport := recordBudgets(t)
	if _, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: 3}); err != nil {
		t.Fatalf("peek: %v", err)
	}
	if report := lastReport(queryMethodPeek); !report.reported || report.retained <= 0 {
		t.Fatalf("the peek reported %+v to the budget hook, want one report holding its items", report)
	}
}

// fieldPeekEngine is a store field with a pop order, and the numbers its pop
// takes first out of a field pushed 1..5 (the heap at priorities 10..50).
type fieldPeekEngine struct {
	field    string
	engine   string
	popOrder []int
}

var fieldPeekEngines = []fieldPeekEngine{
	{"Comments", "fifo", []int{1, 2, 3, 4, 5}},
	{"Photos", "lifo", []int{5, 4, 3, 2, 1}},
	{"Ranked", "heap", []int{5, 4, 3, 2, 1}},
}

// seedPeekPost creates bucket app.Post, which declares one store field of each
// engine, and its document p1.
func seedPeekPost(t testing.TB, s *Server) {
	t.Helper()
	resp := createWithStores(t.(*testing.T), s, "app", "Post", BucketTypeHash,
		StoreDeclaration{Name: "Comments", Engine: "fifoStore"},
		StoreDeclaration{Name: "Photos", Engine: "lifoStore"},
		StoreDeclaration{Name: "Ranked", Engine: "heapStore"},
		StoreDeclaration{Name: "Tags", Engine: "hashStore"},
		StoreDeclaration{Name: "Files", Engine: "blobStore"})
	if !resp.Success {
		t.Fatalf("creating Post: %s", resp.Message)
	}
	if resp, err := s.Insert(InsertRequest{Database: "app", Bucket: "Post", Key: "p1", Data: map[string]interface{}{"title": "p1"}}); err != nil || !resp.Success {
		t.Fatalf("inserting p1: %+v, %v", resp, err)
	}
}

// pushPeekFieldElements pushes {n: 1..count} into p1's field, at priority 10*n.
func pushPeekFieldElements(t testing.TB, s *Server, field string, count int, pad string) {
	t.Helper()
	for n := 1; n <= count; n++ {
		resp, err := s.FieldPushCtx(context.Background(), FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: field, Priority: int64(10 * n),
			Data: map[string]interface{}{"n": int32(n), "pad": pad}})
		if err != nil || !resp.Success {
			t.Fatalf("pushing %d into %s: %+v, %v", n, field, resp, err)
		}
	}
}

func peekFieldRequest(field string, limit int) FieldPeekRequest {
	return FieldPeekRequest{FieldRequest: FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: field}, Limit: limit}
}

func fieldItemNumbers(t testing.TB, items []FieldListEntry) []int {
	t.Helper()
	raws := make([]bson.Raw, 0, len(items))
	for _, item := range items {
		raws = append(raws, item.Element)
	}
	return peekedNumbers(t, raws)
}

// TestFieldPeekAnswersFoundAndItems: a peek of a non-empty field answers
// found true and one item. Items alone does not satisfy it: the CLI's
// not-found line is chosen by Found (cli/declare.go:fieldRead).
func TestFieldPeekAnswersFoundAndItems(t *testing.T) {
	for _, engine := range fieldPeekEngines {
		t.Run(engine.engine, func(t *testing.T) {
			s := newTestServer(t)
			seedPeekPost(t, s)
			pushPeekFieldElements(t, s, engine.field, 5, "")
			resp, err := s.FieldPeek(peekFieldRequest(engine.field, 0))
			if err != nil || !resp.Found || len(resp.Items) != 1 {
				t.Fatalf("peek of a non-empty %s field = %+v, %v; want found true and one item", engine.engine, resp, err)
			}
			if got := fieldItemNumbers(t, resp.Items); !reflect.DeepEqual(got, engine.popOrder[:1]) {
				t.Fatalf("peek = %v, want %v", got, engine.popOrder[:1])
			}
		})
	}
	t.Run("an empty field is found false", func(t *testing.T) {
		s := newTestServer(t)
		seedPeekPost(t, s)
		resp, err := s.FieldPeek(peekFieldRequest("Comments", 3))
		if err != nil || resp.Found || len(resp.Items) != 0 {
			t.Fatalf("peek of an empty field = %+v, %v; want found false", resp, err)
		}
	})
}

// TestFieldPeekItemsCarryIdentity: each item says where its element is, equal
// to what pop returns for the same element, and pop and get still answer
// Element, Position, Priority and EntryID themselves.
func TestFieldPeekItemsCarryIdentity(t *testing.T) {
	for _, engine := range fieldPeekEngines {
		t.Run(engine.engine, func(t *testing.T) {
			s := newTestServer(t)
			seedPeekPost(t, s)
			pushPeekFieldElements(t, s, engine.field, 5, "")
			peeked, err := s.FieldPeek(peekFieldRequest(engine.field, 5))
			if err != nil || len(peeked.Items) != 5 {
				t.Fatalf("peek of 5 = %+v, %v", peeked, err)
			}
			for index, item := range peeked.Items {
				popped, err := s.FieldPopCtx(context.Background(), FieldPopRequest{FieldRequest: peekFieldRequest(engine.field, 0).FieldRequest})
				if err != nil || !popped.Found {
					t.Fatalf("pop %d: %+v, %v", index, popped, err)
				}
				if len(popped.Items) != 1 || !bytes.Equal(item.Element, popped.Items[0].Element) || !slices.Equal(wirePlacementText(item.Position, item.Priority), wirePlacementText(popped.Items[0].Position, popped.Items[0].Priority)) || item.EntryID != popped.Items[0].EntryID {
					t.Fatalf("item %d = %+v, but pop answered %+v", index, item, popped)
				}
				if engine.engine == "heap" && (item.EntryID == "" || item.Priority == nil) {
					t.Fatalf("heap item %d carries no priority or entry id: %+v", index, item)
				}
				if engine.engine != "heap" && (item.Position == nil || *item.Position != int64(engine.popOrder[index]-1)) {
					t.Fatalf("item %d is at position %v, want %d", index, item.Position, engine.popOrder[index]-1)
				}
			}
		})
	}
	t.Run("get still answers Element", func(t *testing.T) {
		s := newTestServer(t)
		seedPeekPost(t, s)
		fieldOK(t)(s.FieldPutCtx(context.Background(), FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Tags", Element: "go", Data: map[string]interface{}{"weight": 3}}))
		got, err := s.FieldGet(FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Tags", Element: "go"})
		if err != nil || !got.Found || len(got.Element) == 0 || got.ElementKey != "go" {
			t.Fatalf("get = %+v, %v; want Element and ElementKey", got, err)
		}
	})
}

// fieldPeekCapRefused is the field half of TestPeekLimitAboveCapRefused.
func fieldPeekCapRefused(t *testing.T) {
	s := newTestServer(t)
	seedPeekPost(t, s)
	for _, engine := range fieldPeekEngines {
		pushPeekFieldElements(t, s, engine.field, 3, "")
		t.Run(engine.engine, func(t *testing.T) {
			resp, err := s.FieldPeek(peekFieldRequest(engine.field, 1001))
			if !errors.Is(err, ErrPeekLimit) || resp != nil {
				t.Fatalf("limit 1001 = %+v, %v; want a refusal", resp, err)
			}
			if !strings.Contains(err.Error(), "1000") || !strings.Contains(err.Error(), "pop()") || !strings.Contains(err.Error(), "list({limit: 1000, after: ...})") {
				t.Fatalf("the refusal does not name the cap, pop() and paging list: %v", err)
			}
			if resp, err := s.FieldPeek(peekFieldRequest(engine.field, 1000)); err != nil || len(resp.Items) != 3 {
				t.Fatalf("limit 1000 = %+v, %v; want the 3 elements there are", resp, err)
			}
		})
	}
}

// fieldPeekNegativeRefused is the field half of TestPeekNegativeLimitRefusedByServer.
func fieldPeekNegativeRefused(t *testing.T) {
	s := newTestServer(t)
	seedPeekPost(t, s)
	for _, engine := range fieldPeekEngines {
		pushPeekFieldElements(t, s, engine.field, 3, "")
		t.Run(engine.engine, func(t *testing.T) {
			if resp, err := s.FieldPeek(peekFieldRequest(engine.field, -1)); !errors.Is(err, ErrPeekLimit) || resp != nil {
				t.Fatalf("limit -1 = %+v, %v; want a refusal", resp, err)
			}
		})
	}
}

// fieldPeekOnHashBlobRefuses is the field half of TestPeekOnHashBTreeBlobRefuses: a peek of a hash or blob
// field is refused by resolveField with wrongVerbErr's text, which is shared
// by every field verb and pinned in cli/testdata/golden/field-errors.golden.
func fieldPeekOnHashBlobRefuses(t *testing.T) {
	s := newTestServer(t)
	seedPeekPost(t, s)
	cases := []struct{ field, engine, family string }{
		{"Tags", "hashStore", "Hash fields take put/get/delete by element key; peek is one of push, pop and peek, which are for fifoStore, lifoStore and heapStore."},
		{"Files", "blobStore", "Blob fields take put/get/delete by element key; peek is one of push, pop and peek, which are for fifoStore, lifoStore and heapStore."},
	}
	for _, tc := range cases {
		for _, limit := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s/limit=%d", tc.field, limit), func(t *testing.T) {
				resp, err := s.FieldPeek(peekFieldRequest(tc.field, limit))
				if !errors.Is(err, ErrFieldWrongVerb) || resp != nil {
					t.Fatalf("peek = %+v, %v; want ErrFieldWrongVerb", resp, err)
				}
				want := fmt.Sprintf(`"peek" is not an operation on %q, which is declared %s. %s`, tc.field, tc.engine, tc.family)
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("the refusal changed:\n got %v\nwant it to contain %s", err, want)
				}
			})
		}
	}
}

// TestPeekLimitOnAnotherFieldVerbIsNotExpressible: only FieldPeekRequest has a
// limit. A limit on FieldRequest would be a field push, pop, put, get, delete
// and len accept and silently ignore.
func TestPeekLimitOnAnotherFieldVerbIsNotExpressible(t *testing.T) {
	limitTagged := func(kind reflect.Type) bool {
		for index := 0; index < kind.NumField(); index++ {
			if strings.Split(kind.Field(index).Tag.Get("bson"), ",")[0] == "limit" {
				return true
			}
		}
		return false
	}
	if limitTagged(reflect.TypeOf(FieldRequest{})) {
		t.Fatal("FieldRequest carries a limit: pop({limit: 3}) would answer one element with no error")
	}
	if !limitTagged(reflect.TypeOf(FieldPeekRequest{})) {
		t.Fatal("FieldPeekRequest carries no limit")
	}
	// A limit sent to a verb that takes none is ignored, not read as a pop's.
	s := newTestServer(t)
	seedPeekPost(t, s)
	pushPeekFieldElements(t, s, "Comments", 3, "")
	payload, err := bson.Marshal(bson.M{"database": "app", "bucket": "Post", "key": "p1", "field": "Comments", "limit": 3})
	if err != nil {
		t.Fatalf("encoding: %v", err)
	}
	answer, err := s.dispatch(context.Background(), transport.NewFrame(transport.OpFieldLen, payload))
	if err != nil || answer.Opcode != transport.OpFieldLen {
		t.Fatalf("dispatching the len: %v, %v", answer, err)
	}
	var counted FieldResponse
	if err := bson.Unmarshal(answer.Payload, &counted); err != nil || counted.Len != 3 || len(counted.Items) != 0 {
		t.Fatalf("len answered %+v, %v; want the count of 3 and no items", counted, err)
	}
}

// TestPeekIsOneConsistentSnapshot: while a writer pushes at the tail and pops
// at the head, every peek of a fifo is a run of consecutive entries, the prefix
// of one pop sequence. A peek assembled from more than one view would show a
// gap or an order that never existed. Bucket and field, 300 peeks of up to 100.
func TestPeekIsOneConsistentSnapshot(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "q", BucketTypeFIFO)
	seedPeekPost(t, s)
	push := func(n int) {
		if resp, err := s.Push(PushRequest{Database: "app", Bucket: "q", Data: map[string]interface{}{"n": int32(n)}}); err != nil || !resp.Success {
			t.Errorf("push %d: %+v, %v", n, resp, err)
		}
		fieldOK(t)(s.FieldPushCtx(context.Background(), FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Comments", Data: map[string]interface{}{"n": int32(n)}}))
	}
	for n := 1; n <= 200; n++ {
		push(n)
	}

	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for n := 201; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			push(n)
			if _, err := s.Pop(PopRequest{Database: "app", Bucket: "q"}); err != nil {
				t.Errorf("pop: %v", err)
			}
			if _, err := s.FieldPopCtx(context.Background(), FieldPopRequest{FieldRequest: FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Comments"}}); err != nil {
				t.Errorf("field pop: %v", err)
			}
		}
	}()
	defer func() {
		close(stop)
		writer.Wait()
	}()

	consecutive := func(numbers []int) bool {
		for i := 1; i < len(numbers); i++ {
			if numbers[i] != numbers[i-1]+1 {
				return false
			}
		}
		return true
	}
	for range 300 {
		bucket, err := s.Peek(PeekRequest{Database: "app", Bucket: "q", Limit: 100})
		if err != nil || len(bucket.Items) != 100 {
			t.Fatalf("bucket peek = %d items, %v", len(bucket.Items), err)
		}
		if numbers := peekedNumbers(t, bucket.Items); !consecutive(numbers) {
			t.Fatalf("a bucket peek is not one pop sequence: %v", numbers)
		}
		field, err := s.FieldPeek(peekFieldRequest("Comments", 100))
		if err != nil || len(field.Items) != 100 {
			t.Fatalf("field peek = %d items, %v", len(field.Items), err)
		}
		if numbers := fieldItemNumbers(t, field.Items); !consecutive(numbers) {
			t.Fatalf("a field peek is not one pop sequence: %v", numbers)
		}
	}
}
