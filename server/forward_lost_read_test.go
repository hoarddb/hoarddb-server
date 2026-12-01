package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestALostForwardedRequestTakesTheReadOrTheWriteAdviceByWhatItStores pins the
// read/write split to what an opcode stores, not to how it is routed.
// Restoration travels as a forwarded read (no ReplEntry), but each document it
// carries is applied by the owner through the ordinary write path, so a lost
// RESTORE_CHUNK or RESTORE_DONE may have changed the bucket: "nothing changed"
// is false for them and they must keep the write advice. A dump chunk is
// routed the same way and stores nothing, so it takes the read advice.
//
// Guard: split the advice on replicationRequired and the restore rows fail.
func TestALostForwardedRequestTakesTheReadOrTheWriteAdviceByWhatItStores(t *testing.T) {
	cases := []struct {
		name string
		op   transport.Opcode
		read bool
	}{
		{"get", transport.OpGet, true},
		{"scan", transport.OpScan, true},
		{"count", transport.OpCount, true},
		{"fifo peek", transport.OpFIFOPeek, true},
		{"dump start", transport.OpDumpStart, true},
		{"dump chunk", transport.OpDumpChunk, true},
		{"dump done", transport.OpDumpDone, true},
		{"put", transport.OpPut, false},
		{"update", transport.OpUpdate, false},
		{"restore start", transport.OpRestoreStart, false},
		{"restore chunk", transport.OpRestoreChunk, false},
		{"restore done", transport.OpRestoreDone, false},
	}
	payload := mustMarshalBSON(t, FindRequest{Database: testDatabase, Bucket: testBucket, Key: "k"})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			advice := forwardLostAdvice(c.op, testDatabase, testBucket, payload)
			saysNothingChanged := strings.Contains(advice, "nothing changed")
			if saysNothingChanged != c.read {
				t.Errorf("%s: advice says nothing changed = %v, want %v: %q",
					c.op, saysNothingChanged, c.read, advice)
			}
			if wrote := strings.Contains(advice, "may have been applied there"); wrote == c.read {
				t.Errorf("%s: advice says a write may have been applied there = %v, want %v: %q",
					c.op, wrote, !c.read, advice)
			}
			if c.read && !strings.Contains(advice, "Retry in a moment") {
				t.Errorf("%s: read advice names no retry: %q", c.op, advice)
			}
			if c.read && !strings.Contains(advice, "run 'nodes'") {
				t.Errorf("%s: read advice does not name the 'nodes' command: %q", c.op, advice)
			}
		})
	}
}
