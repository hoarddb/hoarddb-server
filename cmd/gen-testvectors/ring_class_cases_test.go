package main

import (
	"fmt"
	"slices"
	"testing"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringCarried is what one RING_KEYED request carries: its class byte, and the store verb when the class is
// a store verb (0 otherwise).
type ringCarried struct{ class, verb byte }

// ringServerCarried is every write class, read class and store verb the server's ring wire defines, as the
// pairs an exchange must carry: each write and read class once, and the store verb class once per verb,
// because one row shows one verb. The text is what a failure calls the missing one. The list is written out
// here because next carries no ring-constants.json (that file is the driver tree's, generated from the
// driver wire); the driver tree's own guard holds the rows to that file.
func ringServerCarried() map[ringCarried]string {
	want := map[ringCarried]string{}
	for name, class := range map[string]byte{"insert": hc.OpInsert, "update": hc.OpUpdate, "upsert": hc.OpUpsert, "delete": hc.OpDelete,
		"claim": hc.OpClaim, "ack": hc.OpAck, "release": hc.OpRelease, "extend": hc.OpExtend} {
		want[ringCarried{class: class}] = fmt.Sprintf("write class 0x%02x %s", class, name)
	}
	for _, verb := range ringServerVerbs() {
		if _, exempt := verbsWithoutAnExchange[verb]; exempt {
			continue
		}
		want[ringCarried{class: hc.OpStoreVerb, verb: verb}] = fmt.Sprintf("write class 0x%02x store verb %d %s", hc.OpStoreVerb, verb, ringVerbName(verb))
	}
	for name, class := range map[string]byte{"get": wire.RingClassGet, "peek": wire.RingClassPeek, "store list": wire.RingClassStoreList,
		"store count": wire.RingClassStoreCount, "lease get": wire.RingClassLeaseGet, "store get": wire.RingClassStoreGet,
		"get fields": wire.RingClassGetFields, "nearest": wire.RingClassNearest, "aggregate": wire.RingClassAggregate} {
		want[ringCarried{class: class}] = fmt.Sprintf("read class 0x%02x %s", class, name)
	}
	return want
}

// verbsWithoutAnExchange are the server's store verbs that have no exchange row yet, each with its reason. A
// verb leaves this list when its row lands; a verb above these that is in neither the list nor the corpus
// fails TestEveryRingClassHasAnExchangeVector.
var verbsWithoutAnExchange = map[byte]string{}

// ringServerVerbs is every store verb the server's op codec accepts, found by asking the codec itself with
// each verb byte, so a verb added above VerbPutMany is seen here without anyone editing this file.
func ringServerVerbs() []byte {
	encID, err := store.EncodeComponent("ada")
	if err != nil {
		panic("the probe's document id does not encode: " + err.Error()) // an invariant of the test, not a runtime state
	}
	var accepted []byte
	for verb := 1; verb < 256; verb++ {
		op := hc.Op{Class: hc.OpStoreVerb, BucketID: 1, EncID: encID, Fields: []hc.FieldOp{{FieldID: 1, Verb: byte(verb)}}}
		if _, err := hc.EncodeClientOp(op); err == nil {
			accepted = append(accepted, byte(verb))
		}
	}
	return accepted
}

// ringVerbName is the verb's name for a failure message.
func ringVerbName(verb byte) string {
	names := map[byte]string{hc.VerbPush: "push", hc.VerbPop: "pop", hc.VerbTake: "take", hc.VerbPut: "put", hc.VerbInc: "inc",
		hc.VerbPushMany: "push many", hc.VerbPutMany: "put many"}
	if name, known := names[verb]; known {
		return name
	}
	return "(a verb this guard does not name)"
}

// TestStoreVerbProbeFindsTheServersVerbs: the probe finds exactly the verbs the codec defines today, so a new
// verb moves this list and the guard above asks for its row.
func TestStoreVerbProbeFindsTheServersVerbs(t *testing.T) {
	want := []byte{hc.VerbPush, hc.VerbPop, hc.VerbTake, hc.VerbPut, hc.VerbInc, hc.VerbPushMany, hc.VerbPutMany}
	if got := ringServerVerbs(); !slices.Equal(got, want) {
		t.Fatalf("the op codec accepts store verbs %v, this guard knows %v: a new verb needs an exchange row or an entry in verbsWithoutAnExchange with its reason", got, want)
	}
}

// TestEveryRingClassHasAnExchangeVector: every keyed class and store verb of the ring has a committed
// exchange a driver can replay: a lone RING_KEYED request of that class, answered with a RING_REPLY. A
// request answered with an error does not count, because it shows no reply of the class, and an operation
// inside a RING_BATCH does not count, because a driver sends the lone call in another frame and reads another
// reply.
func TestEveryRingClassHasAnExchangeVector(t *testing.T) {
	want := ringServerCarried()
	rows := map[ringCarried]int{}
	for _, row := range ringGroupVectors(t) {
		if row.Kind != "exchange" || row.Request == nil || row.Response == nil ||
			transport.Opcode(row.Request.Opcode) != transport.OpRingKeyed ||
			transport.Opcode(row.Response.Opcode) != transport.OpRingReply {
			continue
		}
		request, err := wire.DecodeRingKeyed(ringVectorBytes(t, row.Name, row.Request.PayloadHex))
		if err != nil {
			t.Errorf("vector %q: the request is refused: %v", row.Name, err)
			continue
		}
		switch {
		case request.Read != nil:
			rows[ringCarried{class: request.Read.Class}]++
		case request.Op.Class == hc.OpStoreVerb:
			rows[ringCarried{class: hc.OpStoreVerb, verb: request.Op.Fields[0].Verb}]++
		default:
			rows[ringCarried{class: request.Op.Class}]++
		}
	}
	for carried, text := range want {
		if rows[carried] == 0 {
			t.Errorf("no ring exchange vector carries %s: add a RING_KEYED row answered with a RING_REPLY to cmd/gen-testvectors and run 'make vectors'", text)
		}
	}
	for carried := range rows {
		if _, exempt := verbsWithoutAnExchange[carried.verb]; exempt && carried.class == hc.OpStoreVerb {
			continue
		}
		if _, ok := want[carried]; !ok {
			t.Errorf("a ring exchange vector carries class 0x%02x verb %d, which the server's ring wire does not define", carried.class, carried.verb)
		}
	}
}
