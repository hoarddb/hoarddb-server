package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestV14DocsRefreshUnit2 pins the v1.4 wording of the public user pages:
// merged ring behaviour named, stale earlier-engine and pre-refresh text
// gone.
func TestV14DocsRefreshUnit2(t *testing.T) {
	cases := []struct {
		page    string
		want    []string
		notWant []string
	}{
		{
			page: "README.md",
			want: []string{
				"| [Durability](durability.md) | Buffered and memory databases",
				"salted record that cannot log in by itself",
			},
			notWant: []string{
				"Only the password's hash is kept",
			},
		},
		{
			page: "getting-started.md",
			want: []string{
				`"msg":"metrics HTTP server listening"`,
				"alter database app { replication_factor: 2 }",
			},
			notWant: []string{
				`"msg":"metrics server disabled"`,
			},
		},
		{
			page: "installation.md",
			want: []string{
				"salted record that cannot log in by itself",
				"one release at a time",
				"one node at a time",
				"finalize to <n>",
				"The CLI trusts no server by default. Pass -fingerprint SHA256:<hex>",
				"hoarddb fingerprint",
			},
			notWant: []string{
				"only the hash is stored",
				"Upgrading one node at a time is not available",
				"idles at about 200 MiB",
				"got by on 384 MiB",
				"on 512 MiB",
				"At 256 MiB",
				"at 192 MiB",
				"given 3.5 GiB or more",
			},
		},
		{
			page: "compatibility.md",
			want: []string{
				"password key and the TLS private key are sealed under the node key",
				"UNSUPPORTED_VERSION",
				"pre-release",
				"not on npm or PyPI",
				"the version `go.mod` names",
			},
			notWant: []string{
				"the cluster token, the password key",
				"macOS binaries are not code-signed",
				"Go 1.26.9",
				"| 1.4 | v0.4.0 | v0.5.0 | v0.8.8 |",
			},
		},
		{
			page: "replication.md",
			want: []string{
				"replace-node <node> --with <node>@<addr> --key-id <key id>",
				"No shell statement takes a member out yet",
				"[Load a file](ingest.md)",
				"A memory or buffered database keeps one copy",
				"backup-restore.md#when-the-log-refuses-a-damaged-entry",
			},
			notWant: []string{
				"`remove-node` or `replace-node`",
				"A cluster cannot shrink while it holds data",
				"see [HQL](hql-spec.md) for `ingest`",
			},
		},
		{
			page: "cluster-add-a-node.md",
			want: []string{
				"Mixed builds are supported only during an upgrade",
				"one release ahead",
				"more than one release newer",
				"memory database",
				"On any network you do not fully control, start a joining node with `--cluster-identity`",
				"replace-node node-c --with node-c@<addr> --key-id <key id>",
				"join node-d@<addr> --key-id <key id>",
			},
			notWant: []string{
				"Upgrading one node at a time is not available",
				"a newer build cannot join an older cluster",
				"--with <node>@<new address>",
				"whoever reaches the new node's internode port first",
				"whoever reaches its internode port first",
			},
		},
		{
			page: "cluster-upgrade.md",
			want: []string{
				"replace-node <id> --with <id>@<addr> --key-id <key id>",
			},
		},
		{
			page: "backup-restore.md",
			want: []string{
				"| `--settle-queues` |",
				"memory database in memory",
				"this release has no statement that removes the link",
				"in any segment, the active (highest) one included",
				"hoarddb-server -repair-log wal_00014.log:66925270",
			},
			notWant: []string{
				"active (highest) segment is not covered yet",
				"has the measured numbers",
				"6.7 ms",
				"154 s",
				"4.3 hours",
				"170 MiB",
				"about 290 MiB",
				"peaked at about 4 MiB",
				"A dump does not say how a database was kept",
				"1.1 has no statement that removes the link",
			},
		},
		{
			page: "security.md",
			want: []string{
				"replace-node <node> --with <node>@<addr> --key-id <key id>",
				"HOARDDB_QUERY_MAX_RESULT_BYTES",
				"stored_key",
				"alter user admin password",
				"On any network you do not fully control, start a joining node with `--cluster-identity`",
			},
			notWant: []string{
				"When a node copies a bucket in from another node",
				"The numbers are on [Limits](limits.md)",
				"the CLI hashes the new password itself and sends the server only the hash",
				"alter user root password",
				"whoever reaches its internode port first",
			},
		},
		{
			page: "user-management.md",
			want: []string{
				"stored_key",
				"checks the structure of the node's own ring store",
				"create database, create/alter/drop bucket",
				"join, promote, replace-node",
				"store-wide",
			},
			notWant: []string{
				"from which the server computes the two values it stores",
				"`on` and `require` behave the same.",
				"An encrypted node seals `blob` payload files too",
				"| hoardDB",
				"hoarddb-server -reset-password root",
				"store-wide in v1",
				"node add/remove, rebalance, migration, gossip",
				"get, exists, count, list, search, btree scans, blob read",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.page, func(t *testing.T) {
			body := string(repofile.Read(t, "docs/user/"+tc.page))
			for _, want := range tc.want {
				if !strings.Contains(body, want) {
					t.Errorf("%s: missing refreshed text %q", tc.page, want)
				}
			}
			for _, stale := range tc.notWant {
				if strings.Contains(body, stale) {
					t.Errorf("%s: still has stale text %q", tc.page, stale)
				}
			}
		})
	}
	readme := string(repofile.Read(t, "docs/user/README.md"))
	if got := strings.Count(readme, "[Scripting](scripting.md)"); got != 1 {
		t.Errorf("docs/user/README.md: Scripting row appears %d times, want 1", got)
	}
}

// TestV14DocsRefreshUnit2Rework pins more of that wording: precise
// damaged-log scope, the real memory-database refusal, advice-only
// cluster-identity text and accurate platform wording.
func TestV14DocsRefreshUnit2Rework(t *testing.T) {
	cases := []struct {
		page    string
		want    []string
		notWant []string
	}{
		{
			page: "installation.md",
			want: []string{
				"The four build targets are",
			},
			notWant: []string{
				"four release targets",
			},
		},
		{
			page: "compatibility.md",
			want: []string{
				"built and tested for four platforms",
				"only the four in it are supported",
			},
			notWant: []string{
				"released for four platforms",
				"outside the released",
				"no binary ships for it",
			},
		},
		{
			page: "replication.md",
			want: []string{
				"in any segment, the newest one included, is refused at start",
			},
			notWant: []string{
				"A log segment with a damaged entry in its middle is refused at start",
			},
		},
		{
			page: "cluster-add-a-node.md",
			want: []string{
				"memory database <memory> keeps one copy",
			},
			notWant: []string{
				`memory database "<db>"`,
				"Without `--cluster-identity`",
				"accepts the first",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.page, func(t *testing.T) {
			body := string(repofile.Read(t, "docs/user/"+tc.page))
			for _, want := range tc.want {
				if !strings.Contains(body, want) {
					t.Errorf("%s: missing refreshed text %q", tc.page, want)
				}
			}
			for _, stale := range tc.notWant {
				if strings.Contains(body, stale) {
					t.Errorf("%s: still has stale text %q", tc.page, stale)
				}
			}
		})
	}
}
