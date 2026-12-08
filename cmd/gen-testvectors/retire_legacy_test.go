package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestLegacyOpcodeRefusalNamesTheRingAndAllowsTheHandshake: the generator
// refuses a case whose request or setup is an opcode of the retired
// single-engine protocol, and says where the ring equivalent lives. AUTH,
// PING and the ring opcodes are what a ring node serves.
func TestLegacyOpcodeRefusalNamesTheRingAndAllowsTheHandshake(t *testing.T) {
	for _, op := range []transport.Opcode{transport.OpPut, transport.OpCreateDB, transport.OpFIFOPush, transport.OpScan, transport.OpGossip} {
		err := legacyOpcodeRefusal(op)
		if err == nil {
			t.Errorf("legacyOpcodeRefusal(%s) = nil, want a refusal", op)
			continue
		}
		if !strings.Contains(err.Error(), "ring") {
			t.Errorf("legacyOpcodeRefusal(%s) = %q, want it to point at the ring opcodes", op, err)
		}
	}
	allowed := []transport.Opcode{
		transport.OpAuth, transport.OpAuthProof, transport.OpPing, transport.OpRingList, transport.OpRingCount, transport.OpRingKeyed,
		transport.OpRingBatch, transport.OpRingGetMany, transport.OpRingAdmin, transport.OpRingTopology, transport.OpClusterProbe,
	}
	for _, op := range allowed {
		if err := legacyOpcodeRefusal(op); err != nil {
			t.Errorf("legacyOpcodeRefusal(%s) = %v, want nil", op, err)
		}
	}
}

// TestNoCaptureCaseSendsALegacyOpcode: no live capture's request or setup is a
// legacy opcode, so the generator never needs a server that answers one.
func TestNoCaptureCaseSendsALegacyOpcode(t *testing.T) {
	for index, build := range exchangeCases() {
		exchange := build("v000")
		if exchange.retired {
			continue
		}
		for _, step := range append([]call{exchange.request}, exchange.setup...) {
			if err := legacyOpcodeRefusal(step.op); err != nil {
				t.Errorf("case %d %q: %v", index+1, exchange.name, err)
			}
		}
	}
}

// handshakeOpcodes are the requests a single node is captured answering: the login exchange's
// two frames and PING.
var handshakeOpcodes = []transport.Opcode{transport.OpAuth, transport.OpAuthProof, transport.OpPing}

// TestCommittedVectorsHoldNoLegacyRow: the committed corpus has no row whose
// request is a legacy opcode, and the only rows captured from a server are
// the handshake's (AUTH and PING).
func TestCommittedVectorsHoldNoLegacyRow(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range file.Vectors {
		if v.Request != nil {
			if err := legacyOpcodeRefusal(transport.Opcode(v.Request.Opcode)); err != nil {
				t.Errorf("vector %q: %v", v.Name, err)
			}
		}
		if v.Topology == "single" && (v.Request == nil || !slices.Contains(handshakeOpcodes, transport.Opcode(v.Request.Opcode))) {
			t.Errorf("vector %q is a single-engine capture that is not the AUTH, AUTH_PROOF or PING handshake", v.Name)
		}
	}
}

// TestRetiredRowsAreGone: no committed row carries a name on the retired list,
// so the list cannot excuse a row that is still published.
func TestRetiredRowsAreGone(t *testing.T) {
	retired := retiredRows(t)
	if len(retired) != 258 {
		t.Fatalf("the retired list holds %d names, want the 254 retired on 2026-11-28 plus the 4 dropped on 2026-12-03", len(retired))
	}
	for name := range committedRowsByName(t) {
		if retired[name] {
			t.Errorf("row %q is on the retired list and still in the corpus", name)
		}
	}
}
