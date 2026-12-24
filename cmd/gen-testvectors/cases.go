package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson/bsoncodec"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// requestTypes maps each captured request opcode to the server type its
// handler decodes, which is where the wire names come from. The ring opcodes
// take theirs from ringRequestFields.
var requestTypes = map[transport.Opcode]reflect.Type{
	transport.OpAuth:      reflect.TypeFor[server.AuthRequest](),
	transport.OpAuthProof: reflect.TypeFor[server.AuthProof](),
}

// nodeIdentityAuthFields are the AUTH request's names that only the node identity sends, on the
// internode listener; a driver logs in with the exchange and never sends them.
var nodeIdentityAuthFields = []string{"username", "password"}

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
// overwritten, and the ones a client sending is refused.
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
		if op == transport.OpAuth && slices.Contains(nodeIdentityAuthFields, name) {
			continue
		}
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
		// it is what decides a wire name, and reading tags by hand is how a driver
		// gets one wrong. Deprecated only for codec 2.0.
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
	case transport.OpAuthChallenge:
		answerType = reflect.TypeFor[server.AuthChallenge]()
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
		// it is what decides a wire name, and reading tags by hand is how a driver
		// gets one wrong. Deprecated only for codec 2.0.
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

// sessionCases are the PING and login exchanges, numbers 1 to 11 of the table. The login is
// the challenge-response exchange: a two-frame case sends client-first,
// reads the challenge and sends the client-final it computes; a one-frame case is refused
// before a challenge. Numbers 3, 6 and 7 held the token rows and 11 a legacy GET before the
// exchange took them.
func sessionCases() []func(db string) exchangeCase {
	return []func(db string) exchangeCase{
		func(db string) exchangeCase {
			return exchangeCase{
				name: "ping before authentication", group: "session", connection: connFresh,
				notes: "Before a login succeeds only the two login frames are served, so PING is refused NOT_AUTHENTICATED like any " +
					"other request and the connection stays open until the server's login deadline. A driver pings only connections it has logged in.",
				request:     call{op: transport.OpPing},
				wantOpcode:  transport.OpError,
				wantCode:    transport.ErrNotAuthenticated,
				wantMessage: []string{"send AUTH first"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: success", group: "auth", connection: connFresh, noReplay: true,
				notes: loginNotes + " capabilities is varied: the list grows with the server version, so it is not compared and a driver " +
					"must not depend on it being frozen; a driver ignores strings it does not know and sends an option only when the " +
					"server advertised its capability (wire.md section 6). server_final is varied: it signs this run's nonces, and a " +
					"driver verifies it with the ServerKey it derived before it reads any other field of AUTH_OK.",
				login:      &loginScript{proofPassword: rootPassword},
				request:    call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "")},
				wantOpcode: transport.OpAuthChallenge,
				proofWant:  proofAnswer{opcode: transport.OpAuthOK, vary: []string{"capabilities", "server_final"}, field: map[string]any{"success": true, "protocol_version": 1}},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: proof without a challenge", group: "auth", server: "auth", connection: connFresh,
				notes: "AUTH_PROOF as the first frame of a connection: no challenge is waiting, so it is refused as EXCHANGE " +
					"and counts as a failed login of the address.",
				request: call{op: transport.OpAuthProof, payload: server.AuthProof{Message: "c=biws,r=" + vectorNonce(db) + vectorNonce(db) +
					",p=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailExchange,
				wantMessage: []string{"no challenge is waiting on this connection"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: wrong password", group: "auth", server: "auth", connection: connFresh, noReplay: true,
				notes:      loginNotes + " The proof is computed from a wrong password, so the server refuses it as CREDENTIALS.",
				login:      &loginScript{proofPassword: "not-the-password"},
				request:    call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "")},
				wantOpcode: transport.OpAuthChallenge,
				proofWant: proofAnswer{opcode: transport.OpAuthFail, reason: transport.AuthFailCredentials,
					message: []string{"invalid username or password"}},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: unknown user (salt stable)", group: "auth", server: "auth", connection: connFresh, noReplay: true,
				notes: loginNotes + " The account does not exist; the server still answers with a challenge shaped like a " +
					"created account's (the default work factor and salt length) whose salt is the same on every connection " +
					"and every node, so a challenge does not tell whether a name exists. The capture asks twice and requires the " +
					"same salt. The proof is refused with the CREDENTIALS text a wrong password gets.",
				login:      &loginScript{username: "nobody", proofPassword: rootPassword, stableSalt: true},
				request:    call{op: transport.OpAuth, payload: vectorClientFirst(db, "nobody", "")},
				wantOpcode: transport.OpAuthChallenge,
				proofWant: proofAnswer{opcode: transport.OpAuthFail, reason: transport.AuthFailCredentials,
					message: []string{"invalid username or password"}},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: password sent", group: "auth", server: "auth", connection: connFresh,
				notes: "A client-first that also carries a password member: the server never takes a password at login and " +
					"refuses it as EXCHANGE before it looks at anything else. refused_fields names the member a driver never sends.",
				request:     call{op: transport.OpAuth, payload: clientFirstWithPassword{ClientFirst: vectorClientFirst(db, rootUser, ""), Password: rootPassword}},
				refused:     []string{"password"},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailExchange,
				wantMessage: []string{"never takes a password or token at login"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: channel binding requested", group: "auth", server: "auth", connection: connFresh,
				notes: "A client-first whose GS2 header asks for channel binding (p=tls-server-end-point): hoardDB offers " +
					"none, so the header must be exactly \"n,,\".",
				request:     call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "p=tls-server-end-point,,")},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailExchange,
				wantMessage: []string{"channel binding"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: protocol mismatch", group: "auth", server: "auth", connection: connFresh,
				request: call{op: transport.OpAuth, payload: func() clientFirstRequest {
					first := vectorClientFirst(db, rootUser, "")
					first.ProtocolVersion = 2
					return first
				}()},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailProtocolMismatch,
				wantMessage: []string{"server speaks protocol 1, client sent 2"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: second exchange on a logged-in connection", group: "auth",
				notes:       "The harness logged the connection in first; a connection has one login exchange.",
				request:     call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "")},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailAlreadyAuthed,
				wantMessage: []string{"this connection is already logged in as admin"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth refused: rate limited", group: "auth", server: "ratelimit", connection: connFresh, noReplay: true,
				notes: "Before this request, one login exchange with a wrong password is run from the same address on another " +
					"connection; the server refuses the address after HOARDDB_TCP_AUTH_MAX_FAILS=1 failure, before it sends a " +
					"salt, and closes the connection.",
				before:      wrongPasswordElsewhere,
				request:     call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "")},
				wantOpcode:  transport.OpAuthFail,
				wantReason:  transport.AuthFailRateLimited,
				wantMessage: []string{"too many failed"},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "auth exchange: foreign nonce", group: "auth", server: "auth", connection: connFresh, noReplay: true,
				notes: loginNotes + " The client-final names a nonce the server did not send: it is refused as EXCHANGE " +
					"before the proof is checked, and the challenge is spent.",
				login:      &loginScript{proofPassword: rootPassword, foreignNonce: true},
				request:    call{op: transport.OpAuth, payload: vectorClientFirst(db, rootUser, "")},
				wantOpcode: transport.OpAuthChallenge,
				proofWant: proofAnswer{opcode: transport.OpAuthFail, reason: transport.AuthFailExchange,
					message: []string{"the client-final nonce is not the one this server sent"}},
			}
		},
		func(db string) exchangeCase {
			return exchangeCase{
				name: "ping after authentication", group: "session",
				notes:      "PING on a connection that has logged in is a liveness probe. The PONG is answered by the transport layer with no payload.",
				request:    call{op: transport.OpPing},
				wantOpcode: transport.OpPong,
			}
		},
	}
}

// loginNotes opens the notes of every two-frame login vector.
const loginNotes = "A login exchange of two frames: request is client-first and response the server-first " +
	"challenge; proof.request is the client-final the capture computed from that challenge, and proof.response its " +
	"answer. The server nonce, the salt and the work factor (response message), the proof (proof.request message) and " +
	"server-final vary per run and are normalised, so the vector is not replayed byte for byte: a driver runs the " +
	"exchange itself against the server of server_env and checks the answers' shapes and refusals."

// wrongPasswordElsewhere spends the address's one allowed failure on another connection to the
// rate-limited server: a login exchange whose proof is refused.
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
	err = conn.authenticateAs(rootUser, "not-the-password")
	if err == nil || !strings.Contains(err.Error(), "invalid username or password") {
		return fmt.Errorf("a login with a wrong password was not refused with the CREDENTIALS text: %v", err)
	}
	return nil
}
