package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// requestIDPrefix fills the first 12 bytes of every vector's request ID; the
// last four carry the exchange's number.
var requestIDPrefix = []byte("vector-id-v1")

// fixedRequestID is the request ID of exchange number n.
func fixedRequestID(n int) [transport.RequestIDLen]byte {
	var id [transport.RequestIDLen]byte
	copy(id[:], requestIDPrefix)
	binary.BigEndian.PutUint32(id[12:], uint32(n))
	return id
}

// call is one request: an opcode and the server's own request value, or raw
// payload bytes for the payloads that are not BSON.
type call struct {
	op      transport.Opcode
	payload any
	raw     []byte
	// hook, in a setup, is a step that is not a request: it runs between the
	// requests around it (an alteration through the server's own API between
	// two requests) and is not recorded.
	hook func(ctx context.Context, g *generation, db string) error
}

// encode produces the request payload with the server's encoder, nested
// documents sorted (normaliseStored).
func (c call) encode() ([]byte, error) {
	if c.payload == nil {
		return c.raw, nil
	}
	encoded, err := bson.Marshal(c.payload)
	if err != nil {
		return nil, fmt.Errorf("encoding the %s request: %w", c.op, err)
	}
	return canonicalRequest(encoded)
}

// Connection modes of an exchange.
const (
	connAuthenticated = "authenticated"
	connFresh         = "fresh"
)

// exchangeCase is one live capture.
type exchangeCase struct {
	// retired marks a table slot whose vector is gone: the run skips it and keeps its number.
	retired   bool
	name      string
	group     string
	storeType string
	// status is empty for frozen, or "provisional: <what it waits for>".
	status string
	notes  string
	// server names the server the exchange runs on (see generation.target).
	server string
	// fresh runs the exchange on a new server of its profile, alone, because
	// its answer depends on everything the server holds.
	fresh      bool
	connection string
	// username and password authenticate the connection instead of root.
	username string
	password string
	noReplay bool
	// prepare runs before the connection is made: a step through the
	// server's own API (creating a user) that is not a request.
	prepare func(ctx context.Context, g *generation, db string) error
	setup   []call
	// before runs after the setup and before the request: a step that is not
	// a request (stopping a node).
	before  func(ctx context.Context, g *generation, db string) error
	request call
	// login makes the case a two-frame login exchange (login_capture.go): request is
	// client-first, wantOpcode its answer, and proofWant the answer to client-final.
	login     *loginScript
	proofWant proofAnswer
	// refused are request members a driver never sends that the request carries on purpose,
	// to show the server refusing them.
	refused []string

	wantOpcode transport.Opcode
	wantCode   transport.ErrorCode
	wantReason transport.AuthFailReason
	// wantMessage are stable substrings of the answer's message.
	wantMessage []string
	// wantField are top-level answer fields and the value each must have
	// (compared through Extended JSON), checked at capture so a behaviour
	// change stops the generator instead of freezing.
	wantField map[string]any

	vary      []string
	varyPaths []string
	drop      []string
	additive  []string
	absent    []string
}

// capture runs one exchange on its server and returns its vector.
func (g *generation) capture(ctx context.Context, number int, db string, c exchangeCase) (vector, error) {
	if c.login != nil {
		return g.captureLogin(ctx, number, db, c)
	}
	return g.captureOnce(ctx, number, db, c)
}

// captureOnce is one attempt at capture.
func (g *generation) captureOnce(ctx context.Context, number int, db string, c exchangeCase) (vector, error) {
	target, release, err := g.target(ctx, c)
	if err != nil {
		return vector{}, err
	}
	defer release()

	if c.prepare != nil {
		if err := c.prepare(ctx, g, db); err != nil {
			return vector{}, fmt.Errorf("preparing: %w", err)
		}
	}
	conn, err := dial(ctx, target)
	if err != nil {
		return vector{}, err
	}
	defer conn.close()
	if c.connection == "" || c.connection == connAuthenticated {
		username, password := rootUser, rootPassword
		if c.username != "" {
			username, password = c.username, c.password
		}
		if err := conn.authenticateAs(username, password); err != nil {
			return vector{}, fmt.Errorf("authenticating: %w", err)
		}
	}

	var setupSteps []setupStep
	var setupLease string
	for position, step := range c.setup {
		if step.hook != nil {
			if err := step.hook(ctx, g, db); err != nil {
				return vector{}, fmt.Errorf("setup step %d (a hook): %w", position+1, err)
			}
			continue
		}
		payload, err := withSetupLease(step, setupLease).encode()
		if err != nil {
			return vector{}, err
		}
		recorded, err := withSetupLease(step, fixedString).encode()
		if err != nil {
			return vector{}, err
		}
		answer, err := conn.roundTrip(step.op, fixedRequestID(0), payload)
		if err != nil {
			return vector{}, fmt.Errorf("setup step %d (%s): %w", position+1, step.op, err)
		}
		if err := requireSetupSuccess(step.op, answer); err != nil {
			return vector{}, fmt.Errorf("setup step %d: %w", position+1, err)
		}
		if step.op == transport.OpQueueClaim {
			var claimed struct {
				LeaseID string `bson:"lease_id"`
			}
			if err := bson.Unmarshal(answer.Payload, &claimed); err != nil {
				return vector{}, fmt.Errorf("reading the setup claim's lease: %w", err)
			}
			setupLease = claimed.LeaseID
		}
		stepJSON, err := extendedJSON(recorded)
		if err != nil {
			return vector{}, err
		}
		setupSteps = append(setupSteps, setupStep{Opcode: uint8(step.op), OpcodeName: step.op.String(), PayloadJSON: stepJSON})
	}
	if c.before != nil {
		if err := c.before(ctx, g, db); err != nil {
			return vector{}, fmt.Errorf("preparing: %w", err)
		}
	}

	request := withSetupLease(c.request, fixedString)
	sent := withSetupLease(c.request, setupLease)
	requestPayload, err := request.encode()
	if err != nil {
		return vector{}, err
	}
	sentPayload, err := sent.encode()
	if err != nil {
		return vector{}, err
	}
	requestID := fixedRequestID(number)
	answer, err := conn.roundTrip(request.op, requestID, sentPayload)
	if err != nil {
		return vector{}, fmt.Errorf("sending %s: %w", request.op, err)
	}

	built, err := g.record(c, requestID, request, requestPayload, answer)
	if err != nil {
		return vector{}, err
	}
	built.Setup = setupSteps
	return built, nil
}

// setupLeaseMarker, as the lease_id of a lease verb in an exchange, stands for the
// lease the exchange's last setup claim returned, which only the server mints.
// The step is sent with the real id and recorded with the normalised one, and a
// replaying harness fills it from the setup claim's answer.
const setupLeaseMarker = "lease of the setup's last claim"

// withSetupLease returns step with its lease id, when it names the setup's
// lease, set to lease.
func withSetupLease(step call, lease string) call {
	if request, ok := step.payload.(server.LeaseRequest); ok && request.LeaseID == setupLeaseMarker {
		request.LeaseID = lease
		step.payload = request
	}
	return step
}

// record checks the answer against the case and builds its vector.
func (g *generation) record(c exchangeCase, requestID [transport.RequestIDLen]byte, request call, requestPayload []byte, answer *transport.Frame) (vector, error) {
	if answer.RequestID != requestID && answer.RequestID != ([transport.RequestIDLen]byte{}) {
		return vector{}, fmt.Errorf("the answer carries request ID %x, not the request's %x", answer.RequestID, requestID)
	}
	if answer.Opcode != c.wantOpcode {
		return vector{}, fmt.Errorf("%s answered %s, the case expects %s: %s", request.op, answer.Opcode, c.wantOpcode, describePayload(answer.Payload))
	}
	rules := normaliseRules{
		vary:      append(slices.Clone(varyNames), c.vary...),
		varyPaths: c.varyPaths,
		drop:      c.drop,
		replacer:  g.replacer(),
		sortTop:   answer.Opcode == transport.OpError && mapEncodedError(answer.Payload),
	}
	var norm normalised
	var err error
	if answer.Opcode == transport.OpGetFastResponse {
		// A status byte, then the stored document when found.
		norm.payload, err = normaliseGetFast(answer.Payload)
	} else {
		norm, err = normaliseAnswer(answer.Payload, rules)
	}
	if err != nil {
		return vector{}, err
	}

	built := vector{
		Name:       c.name,
		Group:      c.group,
		Kind:       "exchange",
		Status:     statusOf(c.status),
		Notes:      c.notes,
		StoreType:  c.storeType,
		Topology:   g.topologyOf(c.server),
		Replay:     boolPointer(!c.noReplay),
		Connection: connectionOf(c.connection),
		ServerEnv:  g.serverEnvOf(c.server),
	}

	// A raw payload (GET_FAST's, or bytes that are not BSON on purpose) has
	// no Extended JSON form; payload_hex alone carries it.
	var requestJSON json.RawMessage
	if request.payload != nil {
		requestJSON, err = extendedJSON(requestPayload)
		if err != nil {
			return vector{}, err
		}
	}
	allowed, known := allowedFieldsFor(request.op)
	if !known {
		allowed = []string{}
	}
	sent, err := topLevelNames(hex.EncodeToString(requestPayload))
	if request.payload != nil && err == nil {
		for _, name := range sent {
			if !slices.Contains(allowed, name) && !slices.Contains(c.refused, name) {
				return vector{}, fmt.Errorf("the request sends %q, which %s's request type does not allow (allowed: %v)", name, request.op, allowed)
			}
		}
	}
	built.Request = &vectorRequest{
		Opcode:        uint8(request.op),
		OpcodeName:    request.op.String(),
		RequestIDHex:  hex.EncodeToString(requestID[:]),
		PayloadJSON:   requestJSON,
		PayloadHex:    hex.EncodeToString(requestPayload),
		AllowedFields: allowed,
		RefusedFields: c.refused,
	}

	answerJSON := json.RawMessage(nil)
	if answer.Opcode != transport.OpGetFastResponse && len(norm.payload) > 0 {
		answerJSON, err = extendedJSON(norm.payload)
		if err != nil {
			return vector{}, err
		}
	}
	additive := slices.Clone(c.additive)
	additive = append(additive, norm.dropped...)
	if g.topologyOf(c.server) == "single" && isMutationAnswer(answer.Opcode, request.op) {
		additive = append(additive, "copies_confirmed", "replication_factor", "write_outcome")
	}
	slices.Sort(additive)
	built.Response = &vectorResponse{
		Opcode:         uint8(answer.Opcode),
		OpcodeName:     answer.Opcode.String(),
		RequestIDHex:   hex.EncodeToString(answer.RequestID[:]),
		PayloadHex:     hex.EncodeToString(norm.payload),
		PayloadJSON:    answerJSON,
		Fields:         answerFieldsFor(answer.Opcode, request.op),
		Vary:           nonNil(norm.vary),
		AdditiveFields: nonNil(slices.Compact(additive)),
		AbsentFields:   nonNil(c.absent),
	}

	message, err := answerMessage(answer)
	if err != nil {
		return vector{}, err
	}
	message = g.replacer().Replace(message)
	for _, want := range c.wantMessage {
		if !strings.Contains(message, want) {
			return vector{}, fmt.Errorf("the answer's message %q does not contain %q", message, want)
		}
	}
	if err := checkFields(norm.payload, c.wantField); err != nil {
		return vector{}, err
	}
	for _, name := range c.absent {
		if fieldPresent(norm.payload, name) {
			return vector{}, fmt.Errorf("the answer carries %q, which the case says is absent", name)
		}
	}

	switch answer.Opcode {
	case transport.OpError:
		var errorAnswer struct {
			Code         int    `bson:"code"`
			WriteOutcome string `bson:"write_outcome"`
		}
		if err := bson.Unmarshal(answer.Payload, &errorAnswer); err != nil {
			return vector{}, fmt.Errorf("reading the error answer: %w", err)
		}
		if transport.ErrorCode(errorAnswer.Code) != c.wantCode {
			return vector{}, fmt.Errorf("the error code is %d (%s), the case expects %d (%s): %s",
				errorAnswer.Code, transport.ErrorCode(errorAnswer.Code), c.wantCode, c.wantCode, message)
		}
		built.Error = &vectorError{
			Code:            errorAnswer.Code,
			Name:            transport.ErrorCode(errorAnswer.Code).String(),
			WriteOutcome:    errorAnswer.WriteOutcome,
			MessageContains: nonNil(c.wantMessage),
		}
	case transport.OpAuthFail:
		var refusal struct {
			Reason int `bson:"reason"`
		}
		if len(answer.Payload) > 0 {
			if err := bson.Unmarshal(answer.Payload, &refusal); err != nil {
				return vector{}, fmt.Errorf("reading the AUTH_FAIL answer: %w", err)
			}
		}
		if transport.AuthFailReason(refusal.Reason) != c.wantReason {
			return vector{}, fmt.Errorf("the AUTH_FAIL reason is %d, the case expects %d (%s): %s", refusal.Reason, c.wantReason, c.wantReason, message)
		}
		built.AuthFail = &vectorAuthFail{
			Reason:          refusal.Reason,
			Name:            transport.AuthFailReason(refusal.Reason).String(),
			MessageContains: nonNil(c.wantMessage),
		}
	}
	return built, nil
}

// requireSetupSuccess refuses a setup answer that is an error, a refusal, or
// an in-band success:false.
func requireSetupSuccess(op transport.Opcode, answer *transport.Frame) error {
	switch answer.Opcode {
	case transport.OpError, transport.OpAuthFail:
		return fmt.Errorf("%s was refused with %s: %s", op, answer.Opcode, describePayload(answer.Payload))
	}
	if len(answer.Payload) == 0 || answer.Opcode == transport.OpGetFastResponse {
		return nil
	}
	var inBand struct {
		Success *bool `bson:"success"`
	}
	if err := bson.Unmarshal(answer.Payload, &inBand); err != nil {
		return fmt.Errorf("reading the %s answer: %w", op, err)
	}
	if inBand.Success != nil && !*inBand.Success {
		return fmt.Errorf("%s answered success:false: %s", op, describePayload(answer.Payload))
	}
	return nil
}

// answerMessage is the message field of an answer, or "".
func answerMessage(answer *transport.Frame) (string, error) {
	if len(answer.Payload) == 0 || answer.Opcode == transport.OpGetFastResponse {
		return "", nil
	}
	var withMessage struct {
		Message string `bson:"message"`
	}
	if err := bson.Unmarshal(answer.Payload, &withMessage); err != nil {
		return "", fmt.Errorf("reading the answer's message: %w", err)
	}
	return withMessage.Message, nil
}

// checkFields compares top-level answer fields with wanted values through
// relaxed Extended JSON, so the comparison does not depend on Go types.
func checkFields(payload []byte, want map[string]any) error {
	if len(want) == 0 {
		return nil
	}
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		got, err := bson.Raw(payload).LookupErr(name)
		if err != nil {
			return fmt.Errorf("the answer has no %q; the case expects %v: %s", name, want[name], describePayload(payload))
		}
		wantValue, err := bson.Marshal(bson.M{name: want[name]})
		if err != nil {
			return fmt.Errorf("encoding the expected %q: %w", name, err)
		}
		gotValue, err := bson.Marshal(bson.D{{Key: name, Value: got}})
		if err != nil {
			return fmt.Errorf("encoding the answer's %q: %w", name, err)
		}
		wantJSON, err := bson.MarshalExtJSON(bson.Raw(wantValue), false, false)
		if err != nil {
			return fmt.Errorf("rendering the expected %q: %w", name, err)
		}
		gotJSON, err := bson.MarshalExtJSON(bson.Raw(gotValue), false, false)
		if err != nil {
			return fmt.Errorf("rendering the answer's %q: %w", name, err)
		}
		if string(wantJSON) != string(gotJSON) {
			return fmt.Errorf("the answer's %s, the case expects %s: %s", gotJSON, wantJSON, describePayload(payload))
		}
	}
	return nil
}

// fieldPresent reports whether a top-level field is present.
func fieldPresent(payload []byte, name string) bool {
	if len(payload) == 0 {
		return false
	}
	_, err := bson.Raw(payload).LookupErr(name)
	return err == nil
}

// mutationRequests are the requests whose success answers carry the write
// outcome on a cluster (handbook operations.md: the † responses).
var mutationRequests = []transport.Opcode{
	transport.OpPut, transport.OpUpsert, transport.OpBatchPut, transport.OpBatchUpsert, transport.OpFIFOPush, transport.OpLIFOPush, transport.OpHeapPush,
	transport.OpFIFOPop, transport.OpLIFOPop, transport.OpHeapPop, transport.OpDelete, transport.OpUpdate,
	transport.OpBlobWrite, transport.OpBTreeInsert,
	transport.OpFieldPush, transport.OpFieldPop, transport.OpFieldPut, transport.OpFieldDelete,
	transport.OpQueueClaim, transport.OpQueueAck, transport.OpQueueRelease, transport.OpQueueExtend,
	transport.OpDeadRequeue, transport.OpDeadDiscard,
}

// isMutationAnswer says whether an answer is a data mutation's: a success, or
// an error that a cluster stamps with the write outcome.
func isMutationAnswer(answer, request transport.Opcode) bool {
	return answer != transport.OpAuthFail && slices.Contains(mutationRequests, request)
}

// extendedJSON is canonical Extended JSON v2 of a BSON document.
func extendedJSON(payload []byte) (json.RawMessage, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	encoded, err := bson.MarshalExtJSON(bson.Raw(payload), true, false)
	if err != nil {
		return nil, fmt.Errorf("rendering Extended JSON: %w", err)
	}
	return encoded, nil
}

func statusOf(status string) string {
	if status == "" {
		return "frozen"
	}
	return status
}

func connectionOf(connection string) string {
	if connection == "" {
		return connAuthenticated
	}
	return connection
}

func boolPointer(value bool) *bool { return &value }

func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
