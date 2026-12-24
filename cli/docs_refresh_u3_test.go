package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestV14DocsRefreshUnit3 pins the v1.4 wording of the root README and the
// developer-facing user pages (the published tree names them one directory up,
// so README links are matched by file name).
func TestV14DocsRefreshUnit3(t *testing.T) {
	cases := []struct {
		row     string
		page    string
		want    []string
		notWant []string
	}{
		{"R1 memory and buffered databases", "README.md",
			[]string{"storage: memory", "durability: buffered", "/durability.md"}, nil},
		{"R2 scripts", "README.md",
			[]string{"hoarddb -insecure -c 'show databases'", "/scripting.md"}, nil},
		{"R3 MCP", "README.md",
			[]string{"hoarddb-mcp", "/mcp.md"}, nil},
		{"R4 join key and upgrade", "README.md",
			[]string{"join <node>@<host:port> --key-id <key id>", "status upgrade", "finalize to <n>"}, nil},
		{"R5 ingest, plan and seed", "README.md",
			[]string{"hoarddb ingest users.bson --into app.users", "JSON Lines", "hoarddb plan", "hoarddb seed"}, nil},
		{"R6 documentation table links the full list", "README.md",
			[]string{"/README.md"}, nil},
		{"R7 password never crosses the wire", "README.md",
			[]string{"password never crosses the wire", "/security.md"}, nil},
		{"R8 Go version from go.mod", "README.md",
			[]string{"`go` line of `go.mod`"}, []string{"1.26.9"}},
		{"R9 Node.js and Python pre-release", "README.md",
			[]string{"Node.js and Python drivers are pre-release", "not on npm or PyPI"}, nil},
		{"Q1 memory database example", "docs/user/hql-spec.md",
			[]string{"create database cache { replication_factor: 1, storage: memory }"}, nil},
		{"Q2 Go driver PushHeap", "docs/user/hql-spec.md",
			[]string{"Go driver", "Bucket.PushHeap"}, []string{"ringclient"}},
		{"Q3 drop bucket and no drop database", "docs/user/hql-spec.md",
			[]string{"drop bucket User", "no `drop database`"}, nil},
		{"Q4 upgrade statements", "docs/user/hql-spec.md",
			[]string{"status upgrade", "finalize to 8", "finalize to <n>", "cluster-upgrade.md"}, nil},
		{"Q5 if, return, fields and expand", "docs/user/hql-spec.md",
			[]string{"`fields`", "`expand`", "`if`", "`return`"}, nil},
		{"Q6 scripting link", "docs/user/hql-spec.md",
			[]string{"scripting.md"}, nil},
		{"SC1 password source flags", "docs/user/scripting.md",
			[]string{"`--password-file <path>`", "`--password-stdin`",
				"A `-c` or `-f` run never prompts for a password"}, nil},
		{"SC2 storage and durability note", "docs/user/scripting.md",
			[]string{"`storage` is `disk` or `memory`", "`durability` is `durable` or `buffered`"}, nil},
		{"ST1 dead-letter after five deliveries", "docs/user/store-types.md",
			[]string{"delivered 5 times without an `ack` is dead-lettered"},
			[]string{"There is no list of elements that keep failing"}},
		{"ST2 photos declared only", "docs/user/store-types.md",
			[]string{"`Photos blobStore` on `Post` (declared only)"}, nil},
		{"DT1 _id_ UTF-8 and size bound", "docs/user/data-types.md",
			[]string{"valid UTF-8", "1,021 bytes", "(limits.md)"}, nil},
		{"IN1 unknown outcome stops at exit 8", "docs/user/ingest.md",
			[]string{"document the owner answered `unknown` stops the run at exit 8", "same command can run again"}, nil},
		{"IN2 waits out a leader election", "docs/user/ingest.md",
			[]string{"leader election", "30 seconds", "LEASE_LAPSED", "NO_QUORUM", "a document the ring still refuses that way stops the run at exit 2"}, nil},
		{"IN3 loading into a memory database", "docs/user/ingest.md",
			[]string{"memory database", "storage.memory_cap_mb"}, nil},
		{"MC1 reader covers ring reads", "docs/user/mcp.md",
			[]string{"catalog reads and the document and store reads"},
			[]string{"btree scans", "blob reads", "exists, count"}},
		{"IX2 expand and where pointer", "docs/user/indexes.md",
			[]string{"expand", "where", "data-types.md#reading-the-documents-a-list-points-at"}, nil},
		{"HO1 bytes stay on own storage", "docs/user/howto.md",
			[]string{"pointer document", "large-files.md"},
			[]string{"Bytes are a blob. The store lives on the document"}},
	}
	for _, c := range cases {
		t.Run(c.row, func(t *testing.T) {
			body := string(repofile.Read(t, c.page))
			for _, want := range c.want {
				if !strings.Contains(body, want) {
					t.Errorf("%s: missing %q", c.page, want)
				}
			}
			for _, notWant := range c.notWant {
				if strings.Contains(body, notWant) {
					t.Errorf("%s: still says %q", c.page, notWant)
				}
			}
		})
	}
}
