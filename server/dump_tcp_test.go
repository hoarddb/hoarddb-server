package server

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The root gate itself (non-root and unauthenticated identities refused,
// naming the caller) is pinned at the dispatch level in
// TestDumpRequiresRoot (server/dump_test.go): this server has no persistent
// multi-user store yet (cli/unsupported.go's errUsersNotAvailable), so a
// real TCP connection cannot authenticate as anyone but the seeded root
// user, and a session with a fabricated non-root identity is exactly what
// that test builds directly.

// TestTCPServerRestoreOpcodesUnimplementedCleanly proves the six opcodes'
// wiring does not crash the connection when restore's handler bodies do not
// exist yet (task-2 brief: "make sure the unhandled case returns a clean
// 'not yet implemented'/'unknown opcode' style error rather than panicking
// or crashing the connection").
func TestTCPServerRestoreOpcodesUnimplementedCleanly(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	c.login()

	for _, op := range []transport.Opcode{transport.OpRestoreStart, transport.OpRestoreChunk, transport.OpRestoreDone} {
		_ = c.conn.SetDeadline(time.Now().Add(10 * time.Second))
		frame := transport.NewFrame(op, nil)
		if _, err := c.conn.Write(frame.Encode()); err != nil {
			t.Fatalf("write %s: %v", op, err)
		}
		resp, err := transport.DecodeFrame(c.br)
		if err != nil {
			t.Fatalf("connection did not survive %s (not yet implemented): %v", op, err)
		}
		if resp.Opcode != transport.OpError {
			t.Fatalf("%s (not yet implemented) answered %s, want OpError", op, resp.Opcode)
		}
	}

	// The connection must still be usable — an unhandled opcode did not tear
	// it down.
	var health HealthResponse
	c.call(transport.OpHealthCheck, &struct{}{}, &health)
}
