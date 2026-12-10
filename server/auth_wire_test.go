package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func bsonDocument(t *testing.T, v interface{}) bson.M {
	t.Helper()
	raw, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("bson.Unmarshal into map: %v", err)
	}
	return doc
}

func TestAuthRequestWireFieldNames(t *testing.T) {
	doc := bsonDocument(t, &AuthRequest{Username: "alice", Password: "secret", Mechanism: "scram-argon2id", Message: "n,,n=alice,r=x"})
	for _, key := range []string{"username", "password", "mechanism", "message"} {
		if _, ok := doc[key]; !ok {
			t.Fatalf("AuthRequest wire document %v is missing %q", doc, key)
		}
	}

	// A password-only request carries neither exchange key (omitempty), and
	// no AuthRequest has a token key.
	doc = bsonDocument(t, &AuthRequest{Username: "alice", Password: "secret"})
	for _, key := range []string{"mechanism", "message", "token"} {
		if _, ok := doc[key]; ok {
			t.Fatalf("password-only AuthRequest carried %q: %v", key, doc)
		}
	}
}

func TestAuthResponseWireFieldNames(t *testing.T) {
	doc := bsonDocument(t, &AuthResponse{Success: true, ServerFinal: "v=x", Capabilities: []string{"pipelining"}})
	for _, key := range []string{"server_final", "capabilities"} {
		if _, ok := doc[key]; !ok {
			t.Fatalf("AuthResponse wire document %v is missing %q", doc, key)
		}
	}
	for _, key := range []string{"token", "token_expires_at", "token_deadline"} {
		if _, ok := doc[key]; ok {
			t.Fatalf("AuthResponse wire document %v still carries %q; tokens left the wire", doc, key)
		}
	}
}

func TestAuthFailResponseWireFieldNames(t *testing.T) {
	doc := bsonDocument(t, &AuthFailResponse{Reason: uint8(3), Message: "nope"})
	for _, key := range []string{"reason", "message"} {
		if _, ok := doc[key]; !ok {
			t.Fatalf("AuthFailResponse wire document %v is missing %q", doc, key)
		}
	}
}
