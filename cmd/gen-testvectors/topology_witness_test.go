package main

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheTopologyVectorsPublishNoWitnessClientAddress pins the contract BUG-0876
// is about on the shipped vectors: a RING_TOPOLOGY reply carries a witness row
// without the client address the witness committed, because a witness holds no
// password key and refuses every login. The vector file is what a driver is
// written from, so a witness row with an address teaches exactly the dead end
// the server stopped producing.
func TestTheTopologyVectorsPublishNoWitnessClientAddress(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, entry := range file.Vectors {
		if entry.Kind != "exchange" || entry.Request == nil || entry.Response == nil {
			continue
		}
		if entry.Request.Opcode != uint8(transport.OpRingTopology) || entry.Response.Opcode != uint8(transport.OpRingReply) {
			continue
		}
		payload, err := hex.DecodeString(entry.Response.PayloadHex)
		if err != nil {
			t.Fatalf("vector %q: decoding response.payload_hex: %v", entry.Name, err)
		}
		reply, err := wire.DecodeRingTopologyReply(payload)
		if err != nil {
			t.Fatalf("vector %q: decoding the topology reply: %v", entry.Name, err)
		}
		if len(reply.Witnesses) == 0 {
			continue
		}
		checked++
		for _, witness := range reply.Witnesses {
			if witness.ClientAddr != "" {
				t.Errorf("vector %q publishes witness %q at client address %q; a witness refuses every login, so its row is written with an empty client address and the driver skips it. Regenerate with 'make vectors' after the generator writes the row without an address", entry.Name, witness.ID, witness.ClientAddr)
			}
			if witness.DataAddr == "" {
				t.Errorf("vector %q: witness %q has an empty data address; only the client address is cleared, the rest of the row stays", entry.Name, witness.ID)
			}
		}
		if !strings.Contains(strings.ToLower(entry.Notes), "a witness's client address is not published") {
			t.Errorf("vector %q: notes do not say a witness's client address is not published, so a driver reading them still treats the row as a login endpoint: %q", entry.Name, entry.Notes)
		}
	}
	if checked == 0 {
		t.Fatal("no RING_TOPOLOGY exchange vector carries a witness; the witness row contract is unchecked")
	}
}
