package cli

import (
	"os"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestAuditFix07TrustPagesGiveTheCommandThatWorks: the pages about the shared known_servers file
// must not tell a reader to answer a prompt the ring command line does not show.
func TestAuditFix07TrustPagesGiveTheCommandThatWorks(t *testing.T) {
	for _, path := range []string{"docs/user/mcp.md", "clients/mcp/README.md"} {
		found, err := repofile.Find(path)
		if err != nil {
			// The published tree carries the user docs but not the MCP client's own README.
			if path == "docs/user/mcp.md" {
				t.Fatalf("locating %s: %v", path, err)
			}
			continue
		}
		raw, err := os.ReadFile(found)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		page := string(raw)
		if strings.Contains(page, "answer `y`") {
			t.Errorf("%s still tells the reader to answer y to a new server", path)
		}
		if !strings.Contains(page, "hoarddb fingerprint") {
			t.Errorf("%s does not give 'hoarddb fingerprint <data_dir>/keys/server.crt'", path)
		}
	}
}
