package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"testing"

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
		if v.Group != ringGroup || v.Response == nil || len(v.Response.PayloadJSON) == 0 {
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
