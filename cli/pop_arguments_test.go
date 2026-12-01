package cli

import (
	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// popLevels are the two places pop lives: a bucket and one document's store
// field, in the shape peekLevels uses for peek.
var popLevels = []struct {
	name      string
	statement func(arguments string) string
	opcode    transport.Opcode
	reply     interface{}
}{
	{"bucket", func(arguments string) string { return `db.Jobs.pop(` + arguments + `)` },
		transport.OpFIFOPop, server.PopResponse{Found: false, Message: "queue is empty"}},
	{"field", func(arguments string) string { return `db.Post["p1"].Comments.pop(` + arguments + `)` },
		transport.OpFieldPop, server.FieldResponse{Success: true}},
}
