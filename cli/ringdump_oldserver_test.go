package cli

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestDumpRefusesAServerThatCannotAnswer: a server that does not know a request the dump
// needs answers with one of three refusals (spec 2.1). Each one, on the first request the
// dump makes (describe_node) and on a later one (show_databases), stops the run with exit 2,
// no file, and the sentence that names the request, the server's release and the dump that
// server can take, never the server's own text alone.
func TestDumpRefusesAServerThatCannotAnswer(t *testing.T) {
	refusals := map[string]string{
		"admin command": `cmd "describe_node" is not an admin command. Send one of show_databases, describe_database`,
		"request class": "request class 0x8c is neither a write (0x01 to 0x09) nor a read (0x81 to 0x84, 0x87 to 0x8B). Nothing was done; send a class from conventions section 9.1",
		"opcode":        "unsupported opcode 0x2A (request id 7): this server does not implement it",
	}
	for name, text := range refusals {
		for _, call := range []string{"DescribeServers", "ShowDatabases"} {
			stub := leftOutStub(t)
			stub.servers = []dumpServer{{ID: "node-a", Version: "1.1.0"}}
			stub.failures = map[string]error{call: &ringclient.Error{Code: cluster.CodeInvalidArgument, Message: text}}
			outPath := filepath.Join(t.TempDir(), "old.hoarddump")
			code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
			if code != ExitRefused {
				t.Errorf("%s on %s: exit %d, want %d\nstdout: %s\nstderr: %s", name, call, code, ExitRefused, stdout, stderr)
			}
			request, release := "describe_node", "version unknown"
			if call == "ShowDatabases" {
				request, release = "show_databases", "1.1.0"
			}
			want := "This server (" + release + ") does not answer " + request + ", which " + dumpToolName() + " needs to dump "
			if !strings.Contains(stderr, want) || !strings.Contains(stderr, "Dump it with the hoarddb that came with that server") || !strings.Contains(stderr, "No dump file was written.") {
				t.Errorf("%s on %s: the run does not name the request and the dump to take, want %q:\n%s", name, call, want, stderr)
			}
			requireNoDumpFile(t, outPath)
		}
	}
}
