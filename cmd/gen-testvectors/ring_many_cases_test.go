package main

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// manyRow is a committed ring row of push many or put many: its decoded write, and the reply or refusal.
type manyRow struct {
	op      hc.Op
	arg     []byte
	reply   *wire.RingReply
	failure *wire.RingError
}

// manyRowNamed reads the committed ring row called name and decodes its request as a store verb write.
func manyRowNamed(t *testing.T, name string) manyRow {
	t.Helper()
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		payload := ringVectorBytes(t, name, row.Request.PayloadHex)
		// The strict decoder refuses the over-bound frame whole, so the op body is read past the prologue.
		op, err := hc.DecodeClientOp(payload[wire.RingPrologueLen:])
		if err != nil || op.Class != hc.OpStoreVerb || len(op.Fields) != 1 {
			t.Fatalf("row %q does not decode to one store verb write: %+v, %v", name, op, err)
		}
		found := manyRow{op: op, arg: op.Fields[0].Value}
		answer := ringVectorBytes(t, name, row.Response.PayloadHex)
		if row.Error != nil {
			failure, err := wire.DecodeRingError(answer)
			if err != nil {
				t.Fatalf("row %q: its error payload is refused: %v", name, err)
			}
			found.failure = &failure
			return found
		}
		reply, err := wire.DecodeRingReply(answer)
		if err != nil {
			t.Fatalf("row %q: its reply is refused: %v", name, err)
		}
		found.reply = &reply
		return found
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_many_cases.go) and run 'make vectors'", name)
	return manyRow{}
}

// TestManyRowsCarryPushManyAndPutMany: the Go driver's PushMany, PushHeapMany and PutMany (GAP-47 build 1b) are
// held to a push many on a fifoStore (three elements), a push many on a heapStore, and a put many, each with the
// ordinary write acknowledgement.
func TestManyRowsCarryPushManyAndPutMany(t *testing.T) {
	push := manyRowNamed(t, "ring store: push many to a fifoStore")
	var vs struct {
		Vs []bson.Raw `bson:"vs"`
	}
	if err := bson.Unmarshal(push.arg, &vs); err != nil || push.op.Fields[0].Verb != hc.VerbPushMany || len(vs.Vs) != 3 {
		t.Fatalf("the fifo row carries verb %d and %d elements (%v): it needs push many with three", push.op.Fields[0].Verb, len(vs.Vs), err)
	}
	heap := manyRowNamed(t, "ring store: push many to a heapStore")
	var es struct {
		Es []struct {
			P int64  `bson:"p"`
			E string `bson:"e"`
			V []byte `bson:"v"`
		} `bson:"es"`
	}
	if err := bson.Unmarshal(heap.arg, &es); err != nil || heap.op.Fields[0].Verb != hc.VerbPushMany || len(es.Es) < 2 {
		t.Fatalf("the heap row carries verb %d and %d entries (%v): it needs push many with at least two", heap.op.Fields[0].Verb, len(es.Es), err)
	}
	put := manyRowNamed(t, "ring store: put many to a hashStore")
	var kvs struct {
		Kvs []struct {
			K string `bson:"k"`
			V []byte `bson:"v"`
		} `bson:"kvs"`
	}
	if err := bson.Unmarshal(put.arg, &kvs); err != nil || put.op.Fields[0].Verb != hc.VerbPutMany || len(kvs.Kvs) < 2 {
		t.Fatalf("the put row carries verb %d and %d elements (%v): it needs put many with at least two", put.op.Fields[0].Verb, len(kvs.Kvs), err)
	}
	for name, row := range map[string]manyRow{"fifo": push, "heap": heap, "put": put} {
		if row.reply == nil || row.reply.WriteOutcome != "applied" || row.reply.Position == nil || row.reply.Deduped {
			t.Errorf("the %s row's answer is %+v: it needs the ordinary write acknowledgement (applied, a position, not deduped)", name, row.reply)
		}
	}
}

// TestManyRowsShowARetryAndTheRefusals: a retry of the put many answered deduped, the repeated key refused with
// the owner's R3 words, and 1,001 elements refused with R1, each as the answer to a request that decodes.
func TestManyRowsShowARetryAndTheRefusals(t *testing.T) {
	put := manyRowNamed(t, "ring store: put many to a hashStore")
	retry := manyRowNamed(t, "ring store: a deduped retry of a put many")
	if string(retry.arg) != string(put.arg) || retry.reply == nil || !retry.reply.Deduped {
		t.Fatalf("the retry row must repeat the put many's arg and be answered deduped: %+v", retry.reply)
	}
	repeated := manyRowNamed(t, "ring store: put many refused, a key named twice")
	if repeated.failure == nil || repeated.failure.Code != hc.CodeInvalidArgument ||
		!strings.Contains(repeated.failure.Message, "both name key") || !strings.Contains(repeated.failure.Message, "Nothing was written") {
		t.Fatalf("the repeated-key row is answered %+v: it needs INVALID_ARGUMENT with the owner's R3 text", repeated.failure)
	}
	var kvs struct {
		Kvs []struct {
			K string `bson:"k"`
		} `bson:"kvs"`
	}
	if err := bson.Unmarshal(repeated.arg, &kvs); err != nil || len(kvs.Kvs) < 2 {
		t.Fatalf("the repeated-key row's arg: %v", err)
	}
	seen := map[string]bool{}
	repeats := false
	for _, item := range kvs.Kvs {
		repeats = repeats || seen[item.K]
		seen[item.K] = true
	}
	if !repeats {
		t.Fatalf("the repeated-key row names no key twice: %+v", kvs.Kvs)
	}
	over := manyRowNamed(t, "ring store: push many refused, more than 1000 elements")
	var vs struct {
		Vs []bson.Raw `bson:"vs"`
	}
	if err := bson.Unmarshal(over.arg, &vs); err != nil || len(vs.Vs) != 1001 {
		t.Fatalf("the over-bound row carries %d elements (%v): it needs 1001", len(vs.Vs), err)
	}
	if over.failure == nil || over.failure.Code != hc.CodeInvalidArgument || !strings.Contains(over.failure.Message, "takes 1 to 1000 elements") ||
		!strings.Contains(over.failure.Message, "this one has 1001 elements") {
		t.Fatalf("the over-bound row is answered %+v: it needs INVALID_ARGUMENT with R1's text", over.failure)
	}
}
