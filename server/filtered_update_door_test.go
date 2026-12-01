package server

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Build step 12c (document placement spec §6.7, T-38): a filtered update on a
// bucket recorded spread is refused at the client's door, with the fix in the
// text, and nothing is logged.

const spreadUpdateBucket = "Spread"
const wholeUpdateBucket = "Whole"

// filteredUpdateFixText are the pieces a refusal must carry: the thing named,
// then the runnable fix.
func filteredUpdateFixText(bucket, database string) []string {
	return []string{
		`Bucket "` + bucket + `" (database "` + database + `") is declared spread (placement: spread)`,
		"an update matching a filter is refused on a spread bucket",
		"db." + bucket + `.update("ada", {$set: {City: "London"}})`,
		"find them and update each id",
		"create bucket " + bucket + " in " + database + " { type: hash, placement: whole }",
	}
}

func requireFilteredUpdateRefusal(t *testing.T, reply *transport.Frame, bucket, database, what string) {
	t.Helper()
	refusal := decodeErrorFrame(t, reply, what)
	if refusal.Code != 4 {
		t.Errorf("%s: code %d (%q), want 4 INVALID_ARGUMENT", what, refusal.Code, refusal.Message)
	}
	for _, want := range filteredUpdateFixText(bucket, database) {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("%s: message %q does not contain %q", what, refusal.Message, want)
		}
	}
}

func decodeUpdateAnswer(t *testing.T, reply *transport.Frame, what string) UpdateResponse {
	t.Helper()
	if reply.Opcode == transport.OpError {
		t.Fatalf("%s: refused: %+v", what, decodeErrorFrame(t, reply, what))
	}
	var answer UpdateResponse
	if err := bson.Unmarshal(reply.Payload, &answer); err != nil {
		t.Fatalf("%s: decoding the answer: %v", what, err)
	}
	return answer
}

// TestFilteredUpdateRefusedAtDoorOnSpread is T-38, the standalone door
// (Server.fencedDispatch): a filtered or multi update on a spread bucket is
// refused with the fix and nothing changed (a standalone node keeps no log); the same on a whole
// bucket, and a keyed update on a spread one, still work.
func TestFilteredUpdateRefusedAtDoorOnSpread(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	createPlacementBucket(t, s, spreadUpdateBucket, BucketTypeHash, "spread")
	createPlacementBucket(t, s, wholeUpdateBucket, BucketTypeHash, "whole")
	for _, bucket := range []string{spreadUpdateBucket, wholeUpdateBucket} {
		routedInsert(t, s, "app", bucket, "ada", map[string]interface{}{"City": "Paris", "Kind": "x"})
	}
	send := func(req UpdateRequest) *transport.Frame {
		t.Helper()
		reply, err := s.fencedDispatch(context.Background(), requestFrame(t, transport.OpUpdate, req))
		if err != nil {
			t.Fatalf("fencedDispatch: %v", err)
		}
		return reply
	}
	set := map[string]interface{}{"City": "London"}

	for name, req := range map[string]UpdateRequest{
		"filter":       {Database: "app", Bucket: spreadUpdateBucket, Filter: map[string]interface{}{"Kind": "x"}, Set: set},
		"multi":        {Database: "app", Bucket: spreadUpdateBucket, Multi: true, Set: set},
		"multi filter": {Database: "app", Bucket: spreadUpdateBucket, Multi: true, Filter: map[string]interface{}{"Kind": "x"}, Set: set},
	} {
		requireFilteredUpdateRefusal(t, send(req), spreadUpdateBucket, "app", "a "+name+" update on a spread bucket")
	}
	if got := collectionDocumentOf(t, s, "app", spreadUpdateBucket, "ada")["City"]; got != "Paris" {
		t.Errorf("a refused update changed the document: City = %v", got)
	}

	if answer := decodeUpdateAnswer(t, send(UpdateRequest{Database: "app", Bucket: spreadUpdateBucket, Key: "ada", Set: set}), "keyed update on spread"); !answer.Success {
		t.Errorf("a keyed update on a spread bucket was refused: %+v", answer)
	}
	if got := collectionDocumentOf(t, s, "app", spreadUpdateBucket, "ada")["City"]; got != "London" {
		t.Errorf("the keyed update on spread did not apply: City = %v", got)
	}

	if answer := decodeUpdateAnswer(t, send(UpdateRequest{Database: "app", Bucket: wholeUpdateBucket, Filter: map[string]interface{}{"Kind": "x"}, Multi: true, Set: set}), "filtered update on whole"); !answer.Success {
		t.Errorf("a filtered update on a whole bucket was refused: %+v", answer)
	}
	if got := documentOf(t, s, "app", wholeUpdateBucket, "ada")["City"]; got != "London" {
		t.Errorf("the filtered update on a whole bucket did not apply: City = %v", got)
	}
}

// TestKeyedUpdateWithFilterIsAllowedOnSpread is the other side of the step
// 12c line: a keyed update that carries a filter is not a scan, so it is not
// refused on a spread bucket, and it answers as it does on a whole bucket. The
// comparison is with the whole bucket for the same request, so the test does
// not depend on what a keyed filter does: today UpdateCtx applies the keyed
// update whether or not the filter matches. A refusal that ignored the key
// would turn it red.
func TestKeyedUpdateWithFilterIsAllowedOnSpread(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	createPlacementBucket(t, s, spreadUpdateBucket, BucketTypeHash, "spread")
	createPlacementBucket(t, s, wholeUpdateBucket, BucketTypeHash, "whole")
	for _, bucket := range []string{spreadUpdateBucket, wholeUpdateBucket} {
		routedInsert(t, s, "app", bucket, "ada", map[string]interface{}{"City": "Paris", "Kind": "x"})
	}
	keyedWithFilter := func(bucket string, filter map[string]interface{}, city string) UpdateResponse {
		t.Helper()
		req := UpdateRequest{Database: "app", Bucket: bucket, Key: "ada", Filter: filter, Set: map[string]interface{}{"City": city}}
		reply, err := s.fencedDispatch(context.Background(), requestFrame(t, transport.OpUpdate, req))
		if err != nil {
			t.Fatalf("fencedDispatch: %v", err)
		}
		return decodeUpdateAnswer(t, reply, "keyed update with a filter on "+bucket)
	}

	for _, step := range []struct {
		name   string
		filter map[string]interface{}
		city   string
	}{
		{"non-matching", map[string]interface{}{"Kind": "y"}, "London"},
		{"matching", map[string]interface{}{"Kind": "x"}, "Rome"},
	} {
		spreadAnswer := keyedWithFilter(spreadUpdateBucket, step.filter, step.city)
		wholeAnswer := keyedWithFilter(wholeUpdateBucket, step.filter, step.city)
		if !reflect.DeepEqual(spreadAnswer, wholeAnswer) {
			t.Errorf("a keyed update with a %s filter: spread answered %+v, whole answered %+v", step.name, spreadAnswer, wholeAnswer)
		}
		if step.name == "matching" && !spreadAnswer.Success {
			t.Errorf("a keyed update with a matching filter was not applied on spread: %+v", spreadAnswer)
		}
		spreadCity, wholeCity := collectionDocumentOf(t, s, "app", spreadUpdateBucket, "ada")["City"], documentOf(t, s, "app", wholeUpdateBucket, "ada")["City"]
		if spreadCity != wholeCity {
			t.Errorf("after the %s keyed update with a filter: spread City = %v, whole City = %v", step.name, spreadCity, wholeCity)
		}
	}
}
