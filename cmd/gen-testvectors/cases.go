package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsoncodec"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// requestTypes maps each captured request opcode to the server type its
// handler decodes, which is where the wire names come from. The ring opcodes
// take theirs from ringRequestFields.
var requestTypes = map[transport.Opcode]reflect.Type{
	transport.OpAuth: reflect.TypeFor[server.AuthRequest](),
}

// ringRequestFields are the wire names of the BSON ring requests. RING_KEYED and
// CLUSTER_PROBE are binary and have none (their vectors carry payload_hex alone).
var ringRequestFields = map[transport.Opcode][]string{
	transport.OpRingList: ringFieldTable["list"], transport.OpRingCount: ringFieldTable["count"],
	transport.OpRingAdmin: ringFieldTable["admin"], transport.OpRingTopology: ringFieldTable["topology"],
}

// emptyRequests are the requests that carry no payload fields at all: PING.
var emptyRequests = []transport.Opcode{transport.OpPing}

// internalRequestFields are wire names a request type carries that a client
// never sends: node-to-node stamps a client's value is ignored in or
// overwritten, and the ones a client sending is refused (handbook wire.md
// section 3).
var internalRequestFields = []string{
	"admitted", "term", "db_gen", "generation", "generations",
	"dropped_generations", "previous_factor", "max_document_bytes",
	"incarnation", "repair_bound", "repair_read", "result_ceiling",
	"lease_now", "lease_nonce", "epoch",
}

// allowedFieldsFor is the wire names a driver may send for op: the request
// type's names, as the server's own BSON codec derives them, minus the
// internal ones.
func allowedFieldsFor(op transport.Opcode) ([]string, bool) {
	if slices.Contains(emptyRequests, op) {
		return []string{}, true
	}
	if names, ring := ringRequestFields[op]; ring {
		return names, true
	}
	requestType, known := requestTypes[op]
	if !known {
		return nil, false
	}
	var names []string
	for _, name := range wireNames(requestType) {
		if !slices.Contains(internalRequestFields, name) {
			names = append(names, name)
		}
	}
	return nonNil(names), true
}

// wireNames lists a struct's BSON names in field order through the codec's
// own struct-tag parser: an untagged field is its lowercased Go name (never
// its json tag), and an inline struct contributes its own fields.
func wireNames(structType reflect.Type) []string {
	var names []string
	for index := range structType.NumField() {
		field := structType.Field(index)
		if !field.IsExported() {
			continue
		}
		// The codec's own parser in the v1 codec the server encodes with:
		// it is what decides a wire name, and reading tags by hand is what
		// driver-spec 1.9 forbids. Deprecated only for codec 2.0.
		tags, err := bsoncodec.DefaultStructTagParser.ParseStructTags(field) //nolint:staticcheck // SA1019: deliberate, see above
		if err != nil || tags.Skip {
			continue
		}
		if tags.Inline && field.Type.Kind() == reflect.Struct {
			names = append(names, wireNames(field.Type)...)
			continue
		}
		names = append(names, tags.Name)
	}
	return names
}

// answerFieldsFor is every wire name an answer can carry, nested names as
// paths ("buckets[].name"): the answer type's names, so a field the server
// adds behind omitempty changes the vectors even before any capture sets it.
func answerFieldsFor(answer, request transport.Opcode) []string {
	var answerType reflect.Type
	switch answer {
	case transport.OpError:
		answerType = reflect.TypeFor[server.ErrorResponse]()
	case transport.OpAuthFail:
		answerType = reflect.TypeFor[server.AuthFailResponse]()
	case transport.OpAuthOK:
		answerType = reflect.TypeFor[server.AuthResponse]()
	case transport.OpExistsResponse:
		return []string{"exists"}
	default:
		return []string{}
	}
	return nonNil(wirePaths(answerType, ""))
}

// wirePaths is wireNames with the fields of nested structs, element structs
// of slices, and pointed-to structs, as paths. A time, a raw document, a map
// and an interface are leaves.
func wirePaths(structType reflect.Type, prefix string) []string {
	var paths []string
	for index := range structType.NumField() {
		field := structType.Field(index)
		if !field.IsExported() {
			continue
		}
		// The codec's own parser in the v1 codec the server encodes with:
		// it is what decides a wire name, and reading tags by hand is what
		// driver-spec 1.9 forbids. Deprecated only for codec 2.0.
		tags, err := bsoncodec.DefaultStructTagParser.ParseStructTags(field) //nolint:staticcheck // SA1019: deliberate, see above
		if err != nil || tags.Skip {
			continue
		}
		if tags.Inline && field.Type.Kind() == reflect.Struct {
			paths = append(paths, wirePaths(field.Type, prefix)...)
			continue
		}
		path := prefix + tags.Name
		paths = append(paths, path)
		inner, suffix := field.Type, ""
		for inner.Kind() == reflect.Pointer || inner.Kind() == reflect.Slice {
			if inner.Kind() == reflect.Slice {
				suffix = "[]"
			}
			inner = inner.Elem()
		}
		if inner.Kind() == reflect.Struct && inner != reflect.TypeFor[time.Time]() {
			paths = append(paths, wirePaths(inner, path+suffix+".")...)
		}
	}
	return paths
}

// topLevelNames lists a hex-encoded BSON document's top-level field names.
func topLevelNames(payloadHex string) ([]string, error) {
	if payloadHex == "" {
		return nil, nil
	}
	doc, err := decodeHexDocument(payloadHex)
	if err != nil {
		return nil, err
	}
	return documentNames(doc), nil
}

func decodeHex(payloadHex string) ([]byte, error) {
	raw, err := hex.DecodeString(payloadHex)
	if err != nil {
		return nil, fmt.Errorf("not hex: %w", err)
	}
	return raw, nil
}

// exchangeCases is every live capture, in file order: the handshake only. A
// ring node serves AUTH and PING, and every other opcode a driver sends is a
// ring opcode, whose vectors are built in ring_*_cases.go. A case's database
// and request ID are fixed by its table number, so the order is the file's.
func exchangeCases() []func(db string) exchangeCase {
	return sessionCases()
}

// sessionCases are the PING and AUTH exchanges, numbers 1 to 10 of the table.
// Number 11 was a legacy GET before AUTH and is retired with the rest.
func sessionCases() []func(db string) exchangeCase {
	authOK := func(username, password string) server.AuthRequest {
		return server.AuthRequest{Username: username, Password: password, ProtocolVersion: 1, Capabilities: []string{}, Client: "hoarddb-vectors/1"}
	}
	return []func(db string) exchangeCase{
		func(db string) exchangeCase {
			return exchangeCase{
				name: "ping before authentication", group: "session", connection: connFresh,
				notes:      "PING is served before AUTH, so it is a pre-authentication liveness probe. The PONG is answered by the transport layer with no payload.",
				request:    call{op: transport.OpPing},
				wantOpcode: transport.OpPong,
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth with a password", group: "auth", connection: connFresh,
				notes: "capabilities is varied: the list grows with the server version, so it is not compared and a driver " +
					"must not depend on it being frozen. What is frozen is the rule that a driver ignores strings it does not " +
					"know and sends an option only when the server advertised its capability (wire.md section 6).",
				request:    call{op: transport.OpAuth, payload: authOK(rootUser, rootPassword)},
				wantOpcode: transport.OpAuthOK,
				vary:       []string{"capabilities"},
				wantField:  map[string]any{"success": true, "protocol_version": 1},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth with a resumption token", group: "auth", server: "auth", connection: connFresh, noReplay: true,
				notes: "The setup's AUTH mints the token this request presents on the same connection (a refresh); the " +
					"token differs every run, so the request is recorded with it normalised and is not replayed.",
				setup:         []call{{op: transport.OpAuth, payload: authOK(rootUser, rootPassword)}},
				request:       call{op: transport.OpAuth, payload: tokenAuth{username: rootUser}},
				useSetupToken: true,
				wantOpcode:    transport.OpAuthOK,
				vary:          []string{"capabilities"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: wrong password", group: "auth", server: "auth", connection: connFresh,
				request:     call{op: transport.OpAuth, payload: authOK(rootUser, "not-the-password")},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailCredentials,
				wantMessage: []string{"invalid username or password"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: unknown user", group: "auth", server: "auth", connection: connFresh,
				request:     call{op: transport.OpAuth, payload: authOK("nobody", rootPassword)},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailCredentials,
				wantMessage: []string{"invalid username or password"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: invalid token", group: "auth", server: "auth", connection: connFresh,
				request:     call{op: transport.OpAuth, payload: server.AuthRequest{Username: rootUser, ProtocolVersion: 1, Capabilities: []string{}, Client: "hoarddb-vectors/1", Token: "not-a-token"}},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailTokenInvalid,
				wantMessage: []string{"authenticate again with a password"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: expired token", group: "auth", server: "auth", connection: connFresh, noReplay: true,
				notes: "The setup's AUTH mints a one-second token (HOARDDB_TOKEN_TTL=1, HOARDDB_AUTH_SKEW=0); the capture " +
					"waits it out and presents it. Recorded with the token normalised; not replayed.",
				setup: []call{{op: transport.OpAuth, payload: authOK(rootUser, rootPassword)}},
				before: func(ctx context.Context, g *generation, db string) error {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(2500 * time.Millisecond):
						return nil
					}
				},
				request:       call{op: transport.OpAuth, payload: tokenAuth{username: rootUser}},
				useSetupToken: true,
				wantOpcode:    transport.OpAuthFail,
				wantReason:    transport.AuthFailTokenExpired,
				wantMessage:   []string{"AUTH token expired"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: protocol mismatch", group: "auth", server: "auth", connection: connFresh,
				request:     call{op: transport.OpAuth, payload: server.AuthRequest{Username: rootUser, Password: rootPassword, ProtocolVersion: 2, Capabilities: []string{}, Client: "hoarddb-vectors/1"}},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailProtocolMismatch,
				wantMessage: []string{"server speaks protocol 1, client sent 2"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: a second password on one connection", group: "auth",
				notes:       "The harness authenticated the connection with the password first; a connection has one password attempt.",
				request:     call{op: transport.OpAuth, payload: authOK(rootUser, rootPassword)},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailAlreadyAuthed,
				wantMessage: []string{"connection is already authenticated"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: rate limited", group: "auth", server: "ratelimit", connection: connFresh, noReplay: true,
				notes: "Before this request, one AUTH with a wrong password is sent from the same address on another " +
					"connection; the server refuses the address after HOARDDB_TCP_AUTH_MAX_FAILS=1 failure, checks no " +
					"credential, and closes the connection.",
				before:      wrongPasswordElsewhere,
				request:     call{op: transport.OpAuth, payload: authOK(rootUser, rootPassword)},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailRateLimited,
				wantMessage: []string{"too many failed"},
			}
		},
	}
}

// tokenAuth is an AUTH request whose token is the setup's, filled at capture.
type tokenAuth struct {
	username string
}

func (t tokenAuth) with(token string) any {
	return server.AuthRequest{Username: t.username, ProtocolVersion: 1, Capabilities: []string{}, Client: "hoarddb-vectors/1", Token: token}
}

// wrongPasswordElsewhere spends the address's one allowed failure on another
// connection to the rate-limited server.
func wrongPasswordElsewhere(ctx context.Context, g *generation, db string) error {
	running, ok := g.servers["ratelimit"]
	if !ok {
		return fmt.Errorf("the ratelimit server is not running")
	}
	conn, err := dial(ctx, running.endpoint)
	if err != nil {
		return err
	}
	defer conn.close()
	payload, err := bson.Marshal(server.AuthRequest{Username: rootUser, Password: "not-the-password", ProtocolVersion: 1, Capabilities: []string{}})
	if err != nil {
		return fmt.Errorf("encoding AUTH: %w", err)
	}
	answer, err := conn.roundTrip(transport.OpAuth, fixedRequestID(0), payload)
	if err != nil {
		return err
	}
	if answer.Opcode != transport.OpAuthFail {
		return fmt.Errorf("a wrong password answered %s", answer.Opcode)
	}
	return nil
}
