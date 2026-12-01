package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The result budget's tests: query-pipelining spec §8 T-4, T-4b and T-4c, and
// the build doc's TestBudgetChargesEqualEncodedSize and
// TestQueryWalkObservesContext. T-6's accountant cases are in
// query_retention_test.go.

// testBudget and testWalk are the default budget and a never-cancelled walk,
// for tests that call a query's inner walk directly.
func testBudget(method string) *resultBudget {
	return (&Server{}).newResultBudget(method, resultTooLargeError{})
}

func testWalk(method string) *queryWalk {
	return newQueryWalk(context.Background(), method, "app", "test")
}

// setQueryCeiling sets the node's result ceiling on a test configuration.
func setQueryCeiling(cfg *config.Config, ceiling int) {
	cfg.Query.MaxResultBytes = ceiling
}

// budgetReport is what queryBudgetHook saw for the last query of one method.
type budgetReport struct {
	retained  int64
	highWater int64
	reported  bool
}

// recordBudgets installs queryBudgetHook for the test and returns a function
// that yields, and clears, the last report for a method.
func recordBudgets(t *testing.T) func(method string) budgetReport {
	t.Helper()
	var mu sync.Mutex
	reports := map[string]budgetReport{}
	hook := func(method string, retained, highWater int64) {
		mu.Lock()
		reports[method] = budgetReport{retained: retained, highWater: highWater, reported: true}
		mu.Unlock()
	}
	queryBudgetHook.Store(&hook)
	t.Cleanup(func() { queryBudgetHook.Store(nil) })
	return func(method string) budgetReport {
		mu.Lock()
		defer mu.Unlock()
		report := reports[method]
		delete(reports, method)
		return report
	}
}

// pipelinedClient is a raw TLS connection that writes several frames before
// reading any answer, and matches the answers by request ID.
type pipelinedClient struct {
	t    *testing.T
	conn *tls.Conn
	br   *bufio.Reader
}

func dialPipelined(t *testing.T, addr string) *pipelinedClient {
	t.Helper()
	plain := dialTCPServer(t, addr)
	plain.login()
	return &pipelinedClient{t: t, conn: plain.conn, br: plain.br}
}

func requestFrame(t *testing.T, op transport.Opcode, request interface{}) *transport.Frame {
	t.Helper()
	payload, err := bson.Marshal(request)
	if err != nil {
		t.Fatalf("marshalling %s: %v", op, err)
	}
	return transport.NewFrame(op, payload)
}

// decodeErrorFrame decodes an OpError answer, failing if it is not one.
func decodeErrorFrame(t *testing.T, answer *transport.Frame, what string) ErrorResponse {
	t.Helper()
	if answer == nil {
		t.Fatalf("%s: no answer", what)
	}
	if answer.Opcode != transport.OpError {
		t.Fatalf("%s: answered %s, want OpError", what, answer.Opcode)
	}
	var refused ErrorResponse
	if err := bson.Unmarshal(answer.Payload, &refused); err != nil {
		t.Fatalf("%s: decoding the error: %v", what, err)
	}
	return refused
}

// encodedElementBytes is the byte length of the elements of one array field of
// a response as the wire encodes it: the array document less its four-byte
// length and its terminator. It is what the result budget charges for.
func encodedElementBytes(t *testing.T, response interface{}, field string) int64 {
	t.Helper()
	encoded, err := bson.Marshal(response)
	if err != nil {
		t.Fatalf("marshalling the response: %v", err)
	}
	array, err := bson.Raw(encoded).LookupErr(field)
	if err != nil {
		t.Fatalf("the response has no %q field: %v", field, err)
	}
	if array.Type != bson.TypeArray {
		// An empty result marshals as null.
		return 0
	}
	return int64(len(array.Value) - 5)
}

// createTestBucketWithOptions is createTestBucket with create options, such
// as an index declaration.
func createTestBucketWithOptions(t testing.TB, s *Server, db, bucket string, btype BucketType, options map[string]interface{}) {
	t.Helper()
	if _, err := s.CreateDatabase(db); err != nil {
		t.Fatalf("CreateDatabase(%q): %v", db, err)
	}
	created, err := s.CreateBucket(CreateBucketRequest{Database: db, Name: bucket, Type: btype, Options: options})
	if err != nil || !created.Success {
		t.Fatalf("CreateBucket(%q) = %+v, %v", bucket, created, err)
	}
}

// TestBudgetChargesEqualEncodedSize proves R-3 by derivation: for random pages
// of every response type, what the budget still holds when the query returns
// is exactly the byte length of the element array the response marshals to,
// plus the sort keys or distinct keys that shape holds beside its elements.
// So a ceiling C bounds the elements of the frame by C, whatever the
// documents look like.
func TestBudgetChargesEqualEncodedSize(t *testing.T) {
	s := newTestServer(t)
	rng := rand.New(rand.NewSource(3))
	createTestBucketWithOptions(t, s, "app", "mixed", BucketTypeHash, map[string]interface{}{"indices": []string{"tag"}})
	createTestBucket(t, s, "app", "ordered", BucketTypeBTree)
	for i := 0; i < 400; i++ {
		key := fmt.Sprintf("k%04d", i)
		document := map[string]interface{}{
			"tag":  "t",
			"when": float64(rng.Intn(1000)),
			"pad":  strings.Repeat("p", rng.Intn(300)),
			"kind": fmt.Sprintf("kind-%d", rng.Intn(40)),
		}
		if rng.Intn(3) == 0 {
			document["extra"] = []interface{}{int32(i), "x"}
		}
		insertScanDoc(t, s, "app", "mixed", key, document)
		insertScanDoc(t, s, "app", "ordered", key, document)
	}
	lastReport := recordBudgets(t)

	type chargedQuery struct {
		name   string
		method string
		field  string
		run    func(skip, limit int) (response interface{}, extra int64, err error)
	}
	queries := []chargedQuery{
		{"find()", "SCAN", "documents", func(skip, limit int) (interface{}, int64, error) {
			resp, err := s.Scan(ScanRequest{Database: "app", Bucket: "mixed", Skip: skip, Limit: limit})
			return resp, 0, err
		}},
		{"find(filter)", "SCAN", "documents", func(skip, limit int) (interface{}, int64, error) {
			resp, err := s.Scan(ScanRequest{Database: "app", Bucket: "mixed", Filter: map[string]interface{}{"tag": "t"}, Skip: skip, Limit: limit})
			return resp, 0, err
		}},
		{"find(filter, projection)", "SCAN", "documents", func(skip, limit int) (interface{}, int64, error) {
			resp, err := s.Scan(ScanRequest{Database: "app", Bucket: "ordered", Filter: map[string]interface{}{"tag": "t"},
				Projection: map[string]int{"kind": 1, "extra": 1}, Skip: skip, Limit: limit})
			return resp, 0, err
		}},
		{"find(sort) at skip 0", "SCAN", "documents", func(_, limit int) (interface{}, int64, error) {
			resp, err := s.Scan(ScanRequest{Database: "app", Bucket: "mixed", Sort: map[string]int{"when": 1}, Limit: limit})
			if err != nil {
				return nil, 0, err
			}
			// Every document holds a float64 "when": each kept key is its 8
			// value bytes plus 16, and at skip 0 the keys kept are the page's.
			return resp, int64(len(resp.Documents)) * (8 + 16), nil
		}},
		{"search", "SEARCH", "results", func(_, limit int) (interface{}, int64, error) {
			resp, err := s.Search(SearchRequest{Database: "app", Bucket: "mixed", Filter: map[string]interface{}{"tag": "t"}, Limit: limit})
			return resp, 0, err
		}},
		{"btree range", "BTREE_RANGE", "entries", func(_, limit int) (interface{}, int64, error) {
			resp, err := s.RangeQuery(BTreeRangeRequest{Database: "app", Bucket: "ordered", Low: "k0100", Limit: limit})
			return resp, 0, err
		}},
		{"distinct", "DISTINCT", "values", func(int, int) (interface{}, int64, error) {
			resp, err := s.Distinct(DistinctRequest{Database: "app", Bucket: "ordered", Field: "kind"})
			if err != nil {
				return nil, 0, err
			}
			// A distinct value is also charged its seen-set key.
			var keys int64
			for _, value := range resp.Values {
				keys += int64(len(valueToDistinctKey(value)))
			}
			return resp, keys, nil
		}},
	}
	for _, query := range queries {
		t.Run(query.name, func(t *testing.T) {
			for trial := 0; trial < 12; trial++ {
				skip, limit := rng.Intn(120), 1+rng.Intn(150)
				response, extra, err := query.run(skip, limit)
				if err != nil {
					t.Fatalf("skip %d limit %d: %v", skip, limit, err)
				}
				report := lastReport(query.method)
				if !report.reported {
					t.Fatalf("skip %d limit %d: the query returned without reporting a result budget, so nothing bounds what it holds (B-1)", skip, limit)
				}
				if want := encodedElementBytes(t, response, query.field) + extra; report.retained != want {
					t.Fatalf("skip %d limit %d: the budget holds %d bytes for elements that encode to %d: it does not count "+
						"what the frame carries, so the ceiling does not bound the frame (R-3)", skip, limit, report.retained, want)
				}
			}
		})
	}
}

// TestQueryWalkObservesContext: every query executor, given a context that is
// already cancelled, stops within one check interval and returns an error
// that matches context.Canceled.
func TestQueryWalkObservesContext(t *testing.T) {
	s := newTestServer(t)
	createTestBucketWithOptions(t, s, "app", "walked", BucketTypeHash, map[string]interface{}{"indices": []string{"tag"}})
	createTestBucket(t, s, "app", "ordered", BucketTypeBTree)
	const docCount = 1000
	for start := 0; start < docCount; start += 500 {
		batch := make([]map[string]interface{}, 0, 500)
		for i := start; i < start+500; i++ {
			batch = append(batch, map[string]interface{}{"_id_": fmt.Sprintf("k%04d", i), "tag": "t", "n": int32(i)})
		}
		for _, bucket := range []string{"walked", "ordered"} {
			if resp, err := s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: bucket, Data: batch}); err != nil || !resp.Success {
				t.Fatalf("seeding %s: %+v, %v", bucket, resp, err)
			}
		}
	}

	var visitsMu sync.Mutex
	visits := map[string]int{}
	countVisit := func(method string) {
		visitsMu.Lock()
		visits[method]++
		visitsMu.Unlock()
	}
	queryVisitHook.Store(&countVisit)
	t.Cleanup(func() { queryVisitHook.Store(nil) })

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	executors := []struct {
		name   string
		method string
		run    func() error
	}{
		{"find()", "SCAN", func() error {
			_, err := s.ScanCtx(cancelled, ScanRequest{Database: "app", Bucket: "walked", Limit: docCount})
			return err
		}},
		{"find(filter)", "SCAN", func() error {
			_, err := s.ScanCtx(cancelled, ScanRequest{Database: "app", Bucket: "walked", Filter: map[string]interface{}{"tag": "t"}, Limit: docCount})
			return err
		}},
		{"find(sort)", "SCAN", func() error {
			_, err := s.ScanCtx(cancelled, ScanRequest{Database: "app", Bucket: "ordered", Sort: map[string]int{"n": 1}})
			return err
		}},
		{"count(filter)", "COUNT", func() error {
			_, err := s.CountCtx(cancelled, CountRequest{Database: "app", Bucket: "walked", Filter: map[string]interface{}{"tag": "t"}})
			return err
		}},
		{"distinct", "DISTINCT", func() error {
			_, err := s.DistinctCtx(cancelled, DistinctRequest{Database: "app", Bucket: "ordered", Field: "n"})
			return err
		}},
		{"btree range", "BTREE_RANGE", func() error {
			_, err := s.RangeQueryCtx(cancelled, BTreeRangeRequest{Database: "app", Bucket: "ordered"})
			return err
		}},
		{"search", "SEARCH", func() error {
			_, err := s.SearchCtx(cancelled, SearchRequest{Database: "app", Bucket: "walked", Filter: map[string]interface{}{"tag": "t"}})
			return err
		}},
	}
	for _, executor := range executors {
		t.Run(executor.name, func(t *testing.T) {
			visitsMu.Lock()
			visits[executor.method] = 0
			visitsMu.Unlock()
			err := executor.run()
			visitsMu.Lock()
			visited := visits[executor.method]
			visitsMu.Unlock()
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s under a cancelled context returned %v, want an error matching context.Canceled", executor.name, err)
			}
			if visited == 0 || visited > queryCheckInterval {
				t.Errorf("%s visited %d entries under a cancelled context; want between 1 and %d", executor.name, visited, queryCheckInterval)
			}
		})
	}
}

// TestChargeFirstCountsTheDocumentAndNeverRefuses: a peek's first entry is
// exempt from the ceiling, as a pop's entry is, but it still counts, so the
// refusal that follows says "after 1 entries" and not "after 0".
func TestChargeFirstCountsTheDocumentAndNeverRefuses(t *testing.T) {
	budget := (&Server{}).newResultBudget(queryMethodPeek, resultTooLargeError{shape: resultShapePeek})
	oversized := budget.ceiling + 4<<20
	budget.chargeFirst(oversized)
	if budget.documents != 1 || budget.retained != oversized {
		t.Fatalf("after the first charge documents = %d, retained = %d; want 1, %d", budget.documents, budget.retained, oversized)
	}
	err := budget.chargeDocument(1)
	var refused *resultTooLargeError
	if !errors.As(err, &refused) {
		t.Fatalf("the second charge = %v, want a result-too-large refusal", err)
	}
	if refused.documents != 1 {
		t.Fatalf("the refusal counts %d documents, want the exempt first entry's 1", refused.documents)
	}
}
