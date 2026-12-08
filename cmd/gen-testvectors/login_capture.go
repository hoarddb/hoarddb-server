package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The login exchange's vectors. A two-frame case sends client-first with a
// fixed client nonce, reads the challenge, computes client-final from it with the server's own
// authscram package, and records both frames: the first pair as request and response, the second
// as proof. What varies per run (the server nonce, the salt, the proof, server-final) is
// normalised.

// loginScript is how a two-frame case answers the challenge. The case's request is its
// client-first, for the same username.
type loginScript struct {
	// username logs in instead of root.
	username string
	// proofPassword is the password the proof is computed from.
	proofPassword string
	// foreignNonce sends client-final with a nonce the server did not send.
	foreignNonce bool
	// stableSalt asks for a second challenge on another connection and requires the same salt.
	stableSalt bool
}

// proofAnswer is what the server must answer client-final with.
type proofAnswer struct {
	opcode  transport.Opcode
	reason  transport.AuthFailReason
	message []string
	vary    []string
	field   map[string]any
}

// clientFirstRequest is the OpAuth body of the exchange, in the order a driver writes it.
type clientFirstRequest struct {
	Mechanism       string   `bson:"mechanism"`
	Message         string   `bson:"message"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	Capabilities    []string `bson:"capabilities"`
	Client          string   `bson:"client"`
}

// clientFirstWithPassword is client-first that also carries a password: refused.
type clientFirstWithPassword struct {
	ClientFirst clientFirstRequest `bson:",inline"`
	Password    string             `bson:"password"`
}

// vectorNonce is the fixed client nonce of the exchange that uses database db: 24 bytes,
// standard base64, so client-first is the same in every run.
func vectorNonce(db string) string {
	raw := []byte("hoarddb-vector-nonce-" + db)
	fixed := make([]byte, 24)
	copy(fixed, raw)
	return base64.StdEncoding.EncodeToString(fixed)
}

// vectorClientFirst is client-first for username with db's fixed nonce; header replaces "n,,".
func vectorClientFirst(db, username, header string) clientFirstRequest {
	message := "n,,n=" + authscram.EscapeSaslname(username) + ",r=" + vectorNonce(db)
	if header != "" {
		message = header + message[len("n,,"):]
	}
	return clientFirstRequest{Mechanism: authscram.Mechanism, Message: message, ProtocolVersion: 1,
		Capabilities: []string{}, Client: "hoarddb-vectors/1"}
}

// foreignServerNonce is the server half of the nonce the foreign-nonce case sends instead of the
// server's own.
const foreignServerNonce = "bm90IHRoZSBub25jZSB0aGUgc2VydmVyIHNlbnQ="

// captureLogin runs a two-frame case: client-first, then the client-final computed from the
// challenge.
func (g *generation) captureLogin(ctx context.Context, number int, db string, c exchangeCase) (vector, error) {
	target, release, err := g.target(ctx, c)
	if err != nil {
		return vector{}, err
	}
	defer release()
	conn, err := dial(ctx, target)
	if err != nil {
		return vector{}, err
	}
	defer conn.close()

	username := rootUser
	if c.login.username != "" {
		username = c.login.username
	}
	first := c.request
	firstPayload, err := first.encode()
	if err != nil {
		return vector{}, err
	}
	requestID := fixedRequestID(number)
	answer, err := conn.roundTrip(transport.OpAuth, requestID, firstPayload)
	if err != nil {
		return vector{}, fmt.Errorf("sending client-first: %w", err)
	}
	challengeCase := c
	challengeCase.vary = []string{"message"}
	built, err := g.record(challengeCase, requestID, first, firstPayload, answer)
	if err != nil {
		return vector{}, fmt.Errorf("the challenge: %w", err)
	}
	serverFirst, challenge, err := readChallenge(answer, vectorNonce(db))
	if err != nil {
		return vector{}, err
	}
	if c.login.stableSalt {
		if err := g.requireStableSalt(ctx, target, db, username, challenge.Salt); err != nil {
			return vector{}, err
		}
	}

	keys, err := authscram.Derive([]byte(c.login.proofPassword), challenge.Salt, challenge.Params)
	if err != nil {
		return vector{}, fmt.Errorf("deriving the proof's keys at the challenge: %w", err)
	}
	clientFirstBare := vectorClientFirst(db, username, "").Message[len("n,,"):]
	authMessage := authscram.AuthMessage([]byte(clientFirstBare), []byte(serverFirst), challenge.Nonce)
	finalNonce := challenge.Nonce
	if c.login.foreignNonce {
		finalNonce = vectorNonce(db) + foreignServerNonce
	}
	proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
	sent := call{op: transport.OpAuthProof, payload: server.AuthProof{Message: authscram.EncodeClientFinal(finalNonce, proof)}}
	sentPayload, err := sent.encode()
	if err != nil {
		return vector{}, err
	}
	recorded := call{op: transport.OpAuthProof, payload: server.AuthProof{Message: fixedString}}
	recordedPayload, err := recorded.encode()
	if err != nil {
		return vector{}, err
	}
	proofAnswer, err := conn.roundTrip(transport.OpAuthProof, requestID, sentPayload)
	if err != nil {
		return vector{}, fmt.Errorf("sending client-final: %w", err)
	}
	if proofAnswer.Opcode == transport.OpAuthOK {
		if err := checkServerFinal(proofAnswer, keys.ServerKey, authMessage); err != nil {
			return vector{}, err
		}
	}
	proofCase := c
	proofCase.wantOpcode, proofCase.wantReason, proofCase.wantMessage = c.proofWant.opcode, c.proofWant.reason, c.proofWant.message
	proofCase.vary, proofCase.wantField = c.proofWant.vary, c.proofWant.field
	second, err := g.record(proofCase, requestID, recorded, recordedPayload, proofAnswer)
	if err != nil {
		return vector{}, fmt.Errorf("the proof: %w", err)
	}
	built.Proof = &vectorProof{Request: second.Request, Response: second.Response, AuthFail: second.AuthFail}
	return built, nil
}

// readChallenge reads server-first from an AUTH_CHALLENGE and checks it as a client does.
func readChallenge(answer *transport.Frame, clientNonce string) (string, authscram.ServerFirst, error) {
	var challengeBody server.AuthChallenge
	if err := bson.Unmarshal(answer.Payload, &challengeBody); err != nil {
		return "", authscram.ServerFirst{}, fmt.Errorf("reading the challenge: %w", err)
	}
	challenge, err := authscram.ParseServerFirst([]byte(challengeBody.Message), clientNonce)
	if err != nil {
		return "", authscram.ServerFirst{}, fmt.Errorf("the challenge %q fails a client's check: %w", challengeBody.Message, err)
	}
	return challengeBody.Message, challenge, nil
}

// requireStableSalt asks for a second challenge for username on a new connection and requires the
// salt it got the first time.
func (g *generation) requireStableSalt(ctx context.Context, target endpoint, db, username string, salt []byte) error {
	again, err := dial(ctx, target)
	if err != nil {
		return err
	}
	defer again.close()
	payload, err := call{op: transport.OpAuth, payload: vectorClientFirst(db, username, "")}.encode()
	if err != nil {
		return err
	}
	answer, err := again.roundTrip(transport.OpAuth, fixedRequestID(0), payload)
	if err != nil {
		return fmt.Errorf("asking for a second challenge: %w", err)
	}
	if answer.Opcode != transport.OpAuthChallenge {
		return fmt.Errorf("the second client-first for %q answered %s: %s", username, answer.Opcode, describePayload(answer.Payload))
	}
	_, challenge, err := readChallenge(answer, vectorNonce(db))
	if err != nil {
		return err
	}
	if !bytes.Equal(challenge.Salt, salt) {
		return fmt.Errorf("%q was challenged with two salts on two connections; an unknown name's salt is stable", username)
	}
	return nil
}

// checkServerFinal requires an AUTH_OK whose server-final proves the server holds the keys.
func checkServerFinal(answer *transport.Frame, serverKey [authscram.KeyLen]byte, authMessage []byte) error {
	var accepted server.AuthResponse
	if err := bson.Unmarshal(answer.Payload, &accepted); err != nil {
		return fmt.Errorf("reading AUTH_OK: %w", err)
	}
	signature, err := authscram.ParseServerFinal([]byte(accepted.ServerFinal))
	if err != nil {
		return fmt.Errorf("AUTH_OK's server_final %q: %w", accepted.ServerFinal, err)
	}
	if !authscram.CheckServerSignature(serverKey, authMessage, signature[:]) {
		return fmt.Errorf("AUTH_OK's server_final does not check against the keys the capture derived")
	}
	return nil
}
