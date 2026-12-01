package cluster

import "testing"

// TestOpcodecAcceptsVerbsSixAndSeven pins push many (6) and put many (7) in the store verb table
// (GAP-47 §2.1): an owner that refuses them cannot decode the record a client's call writes, and a
// build that accepts verb 8 would take a record no apply knows. The record body is the single
// verb's: one field, one verb byte, one arg.
func TestOpcodecAcceptsVerbsSixAndSeven(t *testing.T) {
	for _, verb := range []byte{VerbPushMany, VerbPutMany} {
		op := opcodecHeader(Op{Class: OpStoreVerb, Fields: []FieldOp{{FieldID: 4, Verb: verb, Value: []byte("arg")}}})
		body, err := EncodeOp(op)
		if err != nil {
			t.Fatalf("encode of verb %d: %v", verb, err)
		}
		got, err := DecodeOp(body)
		if err != nil {
			t.Fatalf("decode of verb %d: %v", verb, err)
		}
		if len(got.Fields) != 1 || got.Fields[0].Verb != verb || string(got.Fields[0].Value) != "arg" {
			t.Fatalf("verb %d after round trip = %+v", verb, got.Fields)
		}
	}
	if VerbPushMany != 6 || VerbPutMany != 7 {
		t.Fatalf("push many is %d and put many %d; the wire numbers them 6 and 7", VerbPushMany, VerbPutMany)
	}
	two := opcodecHeader(Op{Class: OpStoreVerb, Fields: []FieldOp{{FieldID: 4, Verb: VerbPutMany, Value: []byte("a")}, {FieldID: 5, Verb: VerbPutMany, Value: []byte("b")}}})
	if _, err := EncodeOp(two); err == nil {
		t.Fatal("a put many naming two store fields was encoded; one operation names exactly one field")
	}
}
