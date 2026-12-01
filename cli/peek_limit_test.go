package cli

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// peekLevels are the two places peek lives: a bucket and one document's store
// field. statement builds the statement at a level.
var peekLevels = []struct {
	name      string
	statement func(arguments string) string
}{
	{"bucket", func(arguments string) string { return `db.Jobs.peek(` + arguments + `)` }},
	{"field", func(arguments string) string { return `db.Post["p1"].Photos.peek(` + arguments + `)` }},
}

// TestPeekPositionalCountIsRefusedWithTheFix: peek(3) is a usage error naming
// peek({limit: 3}) at both levels, and no request reaches the server. It
// replaces TestFieldPeekWithACountIsNeverSilentlyDropped, whose assertion that
// the refusal names list is the advice this build removes; the property it
// guarded, that an argument is never silently dropped, stays.
func TestPeekPositionalCountIsRefusedWithTheFix(t *testing.T) {
	for _, level := range peekLevels {
		t.Run(level.name, func(t *testing.T) {
			var out bytes.Buffer
			stub, c := newStubServer(t, map[transport.Opcode]interface{}{}, &out)
			c.currentDB = "app"
			err := c.handle(level.statement("3"))
			var usage *UsageError
			if !errors.As(err, &usage) {
				t.Fatalf("%s = %v, want a usage error", level.statement("3"), err)
			}
			for _, want := range []string{"peek(3) is not supported", "option document", "peek({limit: 3})", "without removing"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal lacks %q: %v", want, err)
				}
			}
			if strings.Contains(err.Error(), "list(") {
				t.Errorf("the refusal still points at list, which reads the other end of a lifo: %v", err)
			}
			stub.mu.Lock()
			defer stub.mu.Unlock()
			if len(stub.requests) != 0 {
				t.Errorf("the refused statement sent %v", stub.requests)
			}
		})
	}
}

// TestPeekLimitOptionValidation: the strict reader, shared by both levels,
// refuses anything but a whole limit of 1 or more and any other key, naming
// the accepted form, before a request is sent. A limit above the server's cap
// is not the CLI's to refuse.
func TestPeekLimitOptionValidation(t *testing.T) {
	bad := []struct{ arguments, says string }{
		{`{limit: -1}`, "whole number of 1 or more"},
		{`{limit: 0}`, "whole number of 1 or more"},
		{`{limit: 1.5}`, "whole number of 1 or more"},
		{`{limit: "3"}`, "whole number of 1 or more"},
		{`{limit: true}`, "whole number of 1 or more"},
		{`{lmit: 3}`, "limit"},
		{`{limit: 3, extra: 1}`, "limit"},
		{`{limit: 3}, 1`, "at most one argument"},
		{`abc`, "option document"},
	}
	for _, level := range peekLevels {
		for _, tc := range bad {
			t.Run(level.name+"/"+tc.arguments, func(t *testing.T) {
				var out bytes.Buffer
				stub, c := newStubServer(t, map[transport.Opcode]interface{}{}, &out)
				c.currentDB = "app"
				err := c.handle(level.statement(tc.arguments))
				var usage *UsageError
				if !errors.As(err, &usage) || !strings.Contains(err.Error(), tc.says) || !strings.Contains(err.Error(), "limit") {
					t.Fatalf("%s = %v, want a usage error naming %q and the limit form", level.statement(tc.arguments), err, tc.says)
				}
				stub.mu.Lock()
				defer stub.mu.Unlock()
				if len(stub.requests) != 0 {
					t.Errorf("the refused statement sent %v", stub.requests)
				}
			})
		}
	}

	for _, level := range peekLevels {
		t.Run(level.name+"/an option the server owns is sent", func(t *testing.T) {
			var out bytes.Buffer
			opcode, reply := transport.OpFIFOPeek, interface{}(server.PeekResponse{Found: false, Message: "queue is empty"})
			if level.name == "field" {
				opcode, reply = transport.OpFieldPeek, server.FieldResponse{Success: true}
			}
			stub, c := newStubServer(t, map[transport.Opcode]interface{}{opcode: reply}, &out)
			c.currentDB = "app"
			for _, arguments := range []string{`{limit: 5000}`, `{}`, `{limit: 3.0}`} {
				var usage *UsageError
				if err := c.handle(level.statement(arguments)); errors.As(err, &usage) {
					t.Fatalf("%s was refused by the CLI: %v", level.statement(arguments), err)
				}
			}
			stub.mu.Lock()
			defer stub.mu.Unlock()
			if len(stub.requests) != 3 {
				t.Errorf("sent %v, want three requests: the server owns the cap of 1000", stub.requests)
			}
		})
	}
}
