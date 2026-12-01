package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// callRaw sends one frame and returns the response frame untouched, so a test
// can look at the payload the server actually sent. tcpServerClient.call skips
// decoding an empty payload, which is exactly how the empty not-found frame
// went unnoticed.
func (c *tcpServerClient) callRaw(op transport.Opcode, req any) *transport.Frame {
	c.t.Helper()
	payload, err := bson.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal %s request: %v", op, err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := c.conn.Write(transport.NewFrame(op, payload).Encode()); err != nil {
		c.t.Fatalf("write %s: %v", op, err)
	}
	response, err := transport.DecodeFrame(c.br)
	if err != nil {
		c.t.Fatalf("read response to %s: %v", op, err)
	}
	return response
}

// TestNoResponseMarshalErrorIsDiscarded guards the cause of a swallowed marshal failure: every
// `payload, _ := bson.Marshal(...)` turned a failed encode into an empty frame
// the client could not tell from a miss. A response path reports the failure
// (as an error frame naming the opcode); it never drops it.
func TestNoResponseMarshalErrorIsDiscarded(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing server sources: %v", err)
	}
	fileSet := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fileSet, path, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			assign, ok := node.(*ast.AssignStmt)
			if !ok || len(assign.Lhs) != 2 || len(assign.Rhs) != 1 {
				return true
			}
			call, ok := assign.Rhs[0].(*ast.CallExpr)
			if !ok {
				return true
			}
			callee, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || callee.Sel.Name != "Marshal" {
				return true
			}
			if pkg, ok := callee.X.(*ast.Ident); !ok || pkg.Name != "bson" {
				return true
			}
			if blank, ok := assign.Lhs[1].(*ast.Ident); ok && blank.Name == "_" {
				t.Errorf("%s: bson.Marshal error discarded", fileSet.Position(assign.Pos()))
			}
			return true
		})
	}
}

// TestRespondReportsEncodeFailureWithOpcode pins the other half of the fix: a
// response that cannot be encoded is an OpError frame that names the request
// opcode and the cause, never an empty payload under the success opcode.
func TestRespondReportsEncodeFailureWithOpcode(t *testing.T) {
	request := transport.NewFrameWithID(transport.OpGet, [16]byte{41}, nil)
	unencodable := struct{ Sink chan int }{Sink: make(chan int)}

	response, err := respond(request, transport.OpGetResponse, unencodable)
	if err != nil {
		t.Fatalf("respond returned an error %v; the failure must travel in the frame", err)
	}
	if response.Opcode != transport.OpError {
		t.Fatalf("response opcode = %s, want ERROR", response.Opcode)
	}
	if response.RequestID != request.RequestID {
		t.Errorf("request id = %x, want %x", response.RequestID, request.RequestID)
	}
	var body ErrorResponse
	if err := bson.Unmarshal(response.Payload, &body); err != nil {
		t.Fatalf("decoding the error frame: %v", err)
	}
	if body.Code == int(transport.ErrOK) {
		t.Errorf("error code = %d, which reads as success", body.Code)
	}
	if !strings.Contains(body.Message, transport.OpGet.String()) {
		t.Errorf("message %q does not name the opcode %s", body.Message, transport.OpGet)
	}
}
