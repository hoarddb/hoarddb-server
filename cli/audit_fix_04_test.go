package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestAuditFix04ConfigurationPageSaysWhereTheStartingEnvironmentStays: the page must not say the
// operating system wipes the value, and must point at the file variable that avoids it.
func TestAuditFix04ConfigurationPageSaysWhereTheStartingEnvironmentStays(t *testing.T) {
	page := string(repofile.Read(t, "docs/user/configuration.md"))
	if strings.Contains(page, "The environment value is wiped after use") {
		t.Error("configuration.md still says the environment value is wiped after use")
	}
	if !strings.Contains(page, "/proc/<pid>/environ") {
		t.Error("configuration.md does not say the starting environment stays readable in /proc/<pid>/environ")
	}
}
