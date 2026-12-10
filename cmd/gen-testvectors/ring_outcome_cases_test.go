package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheOversizeHeaderRowNamesARingOpcode: the oversize row's answer is a live capture, but its
// request header is written by the generator, and it named BATCH_PUT (0x20), an opcode of the
// retired single-engine protocol. The length is refused before the opcode is read, so the answer
// is the same whatever the header names; the header must name a ring opcode, or a client reading
// the corpus sees a legacy opcode as sendable (AGENTS.md rule 12, vectors-ring-only-plan slice 2).
func TestTheOversizeHeaderRowNamesARingOpcode(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatalf("decoding the generated vectors: %v", err)
	}
	const name = "an oversize request is answered by its request ID"
	for _, v := range file.Vectors {
		if v.Name != name {
			continue
		}
		header, err := hex.DecodeString(v.RequestHeaderHex)
		if err != nil {
			t.Fatalf("vector %q: decoding request_header_hex: %v", name, err)
		}
		if len(header) != transport.FrameHeaderSize {
			t.Fatalf("vector %q: request_header_hex is %d bytes, want the %d-byte frame header", name, len(header), transport.FrameHeaderSize)
		}
		if got := transport.Opcode(header[5]); got != transport.OpRingList {
			t.Fatalf("vector %q: the request header names opcode 0x%02X (%s); a ring-only corpus names RING_LIST (0x%02X), never an opcode of the retired single-engine protocol: change the header the oversize row is sent with in static.go and regenerate with 'make vectors'",
				name, byte(got), got, byte(transport.OpRingList))
		}
		return
	}
	t.Fatalf("no %q row in the generated vectors", name)
}

// TestRingCorpusCarriesEveryWriteOutcome: the ring's RING_REPLY is the only place a driver reads
// write_outcome, and four outcomes are legal on it. The rows dropped from the corpus as
// legacy-only (vectors-ring-only-plan section 5) were the only samples of applied_degraded, the
// answer a concern wait that ran out gets on the ring, and unknown, the answer of a node that can
// no longer vouch for its copies: without ring rows a driver that must read back before resending
// has no corpus sample at all. Each row is decoded and re-encoded with the server's own codec, so
// the bytes published are the ones a ring node writes, not a hand-built document.
func TestRingCorpusCarriesEveryWriteOutcome(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatalf("decoding the generated vectors: %v", err)
	}
	rowOf := map[string]string{}
	for _, v := range file.Vectors {
		// An OpError row carries write_outcome too (the error rows of TestWriteOutcomeRowsAreAppended); this
		// test is about the acknowledgement.
		if v.Group != ringGroup || v.Response == nil || len(v.Response.PayloadJSON) == 0 || v.Response.Opcode == uint8(transport.OpError) {
			continue
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(v.Response.PayloadJSON, &members); err != nil {
			t.Fatalf("vector %q: decoding payload_json: %v", v.Name, err)
		}
		announced, ok := members["write_outcome"]
		if !ok {
			continue
		}
		var outcome string
		if err := json.Unmarshal(announced, &outcome); err != nil {
			t.Fatalf("vector %q: write_outcome is not a string: %v", v.Name, err)
		}
		rowOf[outcome] = v.Name
		// not_applied is the guard refusing a write: nothing was written and no position was taken, so
		// there are no copies to confirm. Every other outcome acknowledges a durable write.
		if _, ok := members["copies_confirmed"]; !ok && outcome != "not_applied" {
			t.Errorf("vector %q: write_outcome %q without copies_confirmed; an acknowledged write carries how many copies confirmed it", v.Name, outcome)
		}
		payload, err := hex.DecodeString(v.Response.PayloadHex)
		if err != nil {
			t.Fatalf("vector %q: decoding payload_hex: %v", v.Name, err)
		}
		reply, err := wire.DecodeRingReply(payload)
		if err != nil {
			t.Fatalf("vector %q: the server's decoder refuses its own reply: %v", v.Name, err)
		}
		again, err := wire.EncodeRingReply(reply)
		if err != nil {
			t.Fatalf("vector %q: re-encoding the reply: %v", v.Name, err)
		}
		if !bytes.Equal(again, payload) {
			t.Errorf("vector %q: the published bytes are not what the server's encoder writes for the reply they decode to:\n  published: %x\n  encoder:   %x", v.Name, payload, again)
		}
	}
	for _, want := range []string{"applied", "applied_degraded", "not_applied", "unknown"} {
		if _, ok := rowOf[want]; !ok {
			t.Errorf("no ring row carries write_outcome %q; build it in ring_cases.go with wire.EncodeRingReply and regenerate with 'make vectors'", want)
		}
	}
}

// errorOutcomeRows names the rows that show write_outcome on the ring error frame, and the word each
// shows. The three refusal rows and the control carry no word of their own to read back.
var errorOutcomeRows = map[string]string{
	"ring error: UNAVAILABLE of a write, not_applied": "not_applied",
	"ring error: UNAVAILABLE of a write, applied":     "applied",
	"ring error: UNAVAILABLE of a write, unknown":     "unknown",
}

func outcomeRowNamed(t *testing.T, file vectorFile, name string) vector {
	t.Helper()
	for _, v := range file.Vectors {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no %q row in the generated vectors: build it in ring_outcome_cases.go after every existing row and regenerate with 'make vectors'", name)
	return vector{}
}

func memberOf(t *testing.T, payloadHex, member string) (string, bool) {
	t.Helper()
	payload, err := hex.DecodeString(payloadHex)
	if err != nil {
		t.Fatal(err)
	}
	value, err := bson.Raw(payload).LookupErr(member)
	if err != nil {
		return "", false
	}
	return value.StringValue(), true
}

// TestWriteOutcomeRowsAreAppended: the rows that show write_outcome on an error frame exist, say what a
// driver reads from them, and decode (or are refused) as the server's codec says.
func TestWriteOutcomeRowsAreAppended(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatalf("decoding the generated vectors: %v", err)
	}
	for name, want := range errorOutcomeRows {
		row := outcomeRowNamed(t, file, name)
		if got, _ := memberOf(t, row.Response.PayloadHex, "write_outcome"); got != want {
			t.Errorf("%q: write_outcome %q, want %q", name, got, want)
		}
		if row.Error == nil || row.Error.WriteOutcome != want {
			t.Errorf("%q: error.write_outcome %+v, want %q", name, row.Error, want)
		}
	}
	tail := outcomeRowNamed(t, file, "ring batch: the not-attempted tail carries not_applied")
	payload, err := hex.DecodeString(tail.Response.PayloadHex)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := wire.DecodeRingReply(payload)
	if err != nil {
		t.Fatal(err)
	}
	sawApplied, sawTail := false, false
	for _, answer := range reply.Answers {
		if answer.Reply != nil {
			sawApplied = true
			continue
		}
		sawTail = true
		raw, err := wire.EncodeRingError(*answer.Error)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := memberOf(t, hex.EncodeToString(raw), "write_outcome"); got != "not_applied" {
			t.Errorf("a tail answer carries write_outcome %q, want not_applied", got)
		}
	}
	if !sawApplied || !sawTail {
		t.Errorf("the tail row has an applied operation %v and a not-attempted tail %v, want both", sawApplied, sawTail)
	}
	for _, name := range []string{
		"ring error refused: write_outcome with a word outside the three",
		"ring error refused: write_outcome empty",
		"ring error refused: write_outcome before detail",
	} {
		row := outcomeRowNamed(t, file, name)
		raw, err := hex.DecodeString(row.Response.PayloadHex)
		if err != nil {
			t.Fatal(err)
		}
		_, refused := wire.DecodeRingError(raw)
		if row.Kind != "refuse" || row.Refuse == nil || row.Refuse.Direction != "error" || refused == nil || !strings.Contains(refused.Error(), "write_outcome") {
			t.Errorf("%q: kind %q refuse %+v, the server's decoder answered %v; want a refuse row of direction error that names write_outcome", name, row.Kind, row.Refuse, refused)
		}
	}
	control := outcomeRowNamed(t, file, "ring error: write_outcome on another code decodes")
	raw, err := hex.DecodeString(control.Response.PayloadHex)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := wire.DecodeRingError(raw)
	if err != nil || decoded.Code != hc.CodeNotOwner {
		t.Errorf("the positive control decodes to %+v, %v; want NOT_OWNER", decoded, err)
	}
	if got, _ := memberOf(t, control.Response.PayloadHex, "write_outcome"); got == "" {
		t.Errorf("the positive control carries no write_outcome")
	}
}

// TestEveryErrorRowDecodesWithTheReleasedWire: a driver built on the released wire module (it drops a
// top-level member it does not know) reads every error answer of the corpus, the rows that carry
// write_outcome included, as the same code and message the server wrote. This is what keeps the new member
// from breaking a driver that has not learned it.
func TestEveryErrorRowDecodesWithTheReleasedWire(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatalf("decoding the generated vectors: %v", err)
	}
	checked, withOutcome := 0, 0
	for _, v := range file.Vectors {
		if v.Group != ringGroup || v.Kind != "exchange" || v.Response == nil || v.Response.Opcode != uint8(transport.OpError) {
			continue
		}
		payload, err := hex.DecodeString(v.Response.PayloadHex)
		if err != nil {
			t.Fatalf("vector %q: %v", v.Name, err)
		}
		ours, err := wire.DecodeRingError(payload)
		if err != nil {
			t.Errorf("vector %q: the server's decoder refuses its own row: %v", v.Name, err)
			continue
		}
		released, err := ringwire.DecodeRingError(payload)
		if err != nil {
			t.Errorf("vector %q: the released wire module refuses the row: %v", v.Name, err)
			continue
		}
		if uint16(released.Code) != uint16(ours.Code) || released.Message != ours.Message {
			t.Errorf("vector %q: the released wire reads code %d %q, the server wrote %d %q", v.Name, released.Code, released.Message, ours.Code, ours.Message)
		}
		checked++
		if ours.WriteOutcome != "" {
			withOutcome++
		}
	}
	if checked == 0 || withOutcome < 4 {
		t.Fatalf("checked %d error rows, %d with write_outcome; want the whole corpus and at least the four new rows", checked, withOutcome)
	}
}

// adminOutcomeRows names the rows that show write_outcome on the error frame of a create_bucket, and the
// word each shows: a first step that took no effect, one whose outcome is unknown, and a create that
// partly ran, whose later step never says not_applied.
var adminOutcomeRows = map[string]string{
	"ring admin: create_bucket that did not start": "not_applied",
	"ring admin: create_bucket unknown outcome":    "unknown",
	"ring admin: create_bucket that partly ran":    "unknown",
}

// TestWriteOutcomeAdminRowsAreAppended: the admin rows exist, carry their word as the server's codec writes
// it, and answer a create_bucket request.
func TestWriteOutcomeAdminRowsAreAppended(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatalf("decoding the generated vectors: %v", err)
	}
	for name, want := range adminOutcomeRows {
		row := outcomeRowNamed(t, file, name)
		if got, _ := memberOf(t, row.Response.PayloadHex, "write_outcome"); got != want {
			t.Errorf("%q: write_outcome %q, want %q", name, got, want)
		}
		if row.Error == nil || row.Error.WriteOutcome != want {
			t.Errorf("%q: error.write_outcome %+v, want %q", name, row.Error, want)
		}
		if row.Request == nil || row.Request.Opcode != uint8(transport.OpRingAdmin) {
			t.Errorf("%q: the request is not a RING_ADMIN frame: %+v", name, row.Request)
		}
	}
}
