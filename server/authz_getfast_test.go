package server

import (
	"context"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests cover one defect. The authorization gate found a frame's database by
// decoding its payload as BSON, and GET_FAST's payload is a compact binary
// layout, so every GET_FAST was refused once an undecodable
// payload became a refusal. They run over the driver listener because the defect
// lived between the listener and the handler: a direct handleGetFast call
// never meets the gate.

// mustGetFastPayload encodes a GET_FAST request with the production encoder.
func mustGetFastPayload(t *testing.T, database, bucket, key string) []byte {
	t.Helper()
	payload, err := transport.MarshalGetFast(transport.GetFastRequest{Database: database, Bucket: bucket, Key: key})
	if err != nil {
		t.Fatalf("encoding GET_FAST for %s.%s/%s: %v", database, bucket, key, err)
	}
	return payload
}

// answerText renders an answer for a failure message: an error frame as its
// message, anything else as its opcode.
func answerText(answer *transport.Frame) string {
	if answer.Opcode != transport.OpError {
		return answer.Opcode.String()
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(answer.Payload, &refusal); err != nil {
		return fmt.Sprintf("ERROR with an unreadable payload (%v)", err)
	}
	return fmt.Sprintf("ERROR code %d: %s", refusal.Code, refusal.Message)
}

// refusalMessage returns the message of an error frame, failing the test when
// the answer is anything else.
func refusalMessage(t *testing.T, answer *transport.Frame) string {
	t.Helper()
	if answer.Opcode != transport.OpError {
		t.Fatalf("answered %s; want %s", answer.Opcode, transport.OpError)
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(answer.Payload, &refusal); err != nil {
		t.Fatalf("decoding the refusal: %v", err)
	}
	return refusal.Message
}

// TestGateAndRouterAgreeOnTheScopeOfEveryScopedOpcode is the guard
// that asks for one reader. The gate (frameScope) and the cluster's router (handleClientFrame)
// each read the bucket and database a frame names, and they read GET_FAST
// differently until the router was given the gate's reader. Every opcode the
// authorization table scopes is read both ways here, from a payload in the
// encoding its handler decodes, and the two must agree on a scope that names
// something. An opcode with a layout of its own needs a sample in
// wireLayoutSamples and a case in hasWireLayoutPayload; adding one without the
// other fails here.
func TestGateAndRouterAgreeOnTheScopeOfEveryScopedOpcode(t *testing.T) {
	wireLayoutSamples := map[transport.Opcode][]byte{
		transport.OpGetFast: mustGetFastPayload(t, "app", "events", "k01"),
	}
	bsonSample := mustMarshalBSON(t, map[string]interface{}{"database": "app", "bucket": "events", "name": "events", "key": "k01"})

	for op, rule := range opRules {
		if rule.Scope == ScopeNone {
			continue
		}
		sample, hasLayout := wireLayoutSamples[op]
		if hasLayout != hasWireLayoutPayload(op) {
			t.Errorf("%s: wireLayoutSamples has a sample = %v but hasWireLayoutPayload = %v; they must name the same opcodes", op, hasLayout, hasWireLayoutPayload(op))
			continue
		}
		if !hasLayout {
			sample = bsonSample
		}
		frame := transport.NewFrame(op, sample)

		gateBucket, gateDatabase, err := frameScope(frame)
		if err != nil {
			t.Errorf("%s: the gate cannot read a payload in the encoding its handler decodes: %v", op, err)
			continue
		}
		routerBucket, routerDatabase, err := scopeOfFrame(frame, decodeFrameMeta(frame.Payload))
		if err != nil {
			t.Errorf("%s: the router cannot read it: %v", op, err)
			continue
		}
		if gateBucket != routerBucket || gateDatabase != routerDatabase {
			t.Errorf("%s: the gate reads bucket %q in database %q, the router reads bucket %q in database %q", op, gateBucket, gateDatabase, routerBucket, routerDatabase)
		}
		if gateDatabase == "" {
			t.Errorf("%s: the scope the gate and router agree on names no database", op)
		}
	}
}

// TestGateScopesGetFastByItsWireLayout pins the gate's own decision, without a
// listener: the database a GET_FAST frame is checked against is the one its
// compact layout names, and a payload that layout cannot read is refused.
func TestGateScopesGetFastByItsWireLayout(t *testing.T) {
	s := newTestServer(t)

	sess := &transport.Session{}
	sess.SetIdentity(transport.Identity{
		Username: "alice", Roles: []string{"reader"}, Databases: []string{"app"},
		Grants: []transport.ScopedGrant{{Role: "reader", DB: "app"}},
	})
	ctx := transport.WithSession(context.Background(), sess)

	for _, tt := range []struct {
		name       string
		payload    []byte
		authorized bool
	}{
		{"the granted database", mustGetFastPayload(t, "app", "events", "k01"), true},
		{"another database", mustGetFastPayload(t, "secret", "vault", "k01"), false},
		{"BSON naming the granted database", mustMarshalBSON(t, FindRequest{Database: "app", Bucket: "events", Key: "k01"}), false},
		{"truncated", []byte{200, 'a', 'p', 'p'}, false},
		{"empty payload", nil, false},
		{"no database", mustGetFastPayload(t, "", "events", "k01"), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := s.authorize(ctx, transport.NewFrame(transport.OpGetFast, tt.payload))
			if tt.authorized && err != nil {
				t.Errorf("alice (reader@app) was refused a GET_FAST on her own database: %v", err)
			}
			if !tt.authorized && err == nil {
				t.Error("alice (reader@app) was authorized for a GET_FAST the gate could not scope to \"app\"")
			}
		})
	}
}
