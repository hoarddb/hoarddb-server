package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestDumpSnapshotsUnavailableNamesTheFix: the refusal of a node that has not finished opening
// its cluster names trying again shortly and restarting the server when it keeps failing, and
// never points at the retired cluster.enabled setting.
func TestDumpSnapshotsUnavailableNamesTheFix(t *testing.T) {
	err := dumpSnapshotsUnavailable()
	if err.Code != cluster.CodeUnavailable {
		t.Errorf("dumpSnapshotsUnavailable code = %s, want UNAVAILABLE", err.Code)
	}
	for _, want := range []string{"finished opening its ring cluster", "run the command again in a few seconds", "run 'nodes'", "restart hoarddb-server"} {
		if !strings.Contains(err.Message, want) {
			t.Errorf("the refusal %q does not name %q", err.Message, want)
		}
	}
	if strings.Contains(err.Message, "cluster.enabled") {
		t.Errorf("the refusal %q points at the retired cluster.enabled setting", err.Message)
	}
}

// TestDumpDeniedClassOnlyDoesNotNameADatabase: a class-only denial has no database the dump
// named, so its text says the user reads on no database and names the fix.
func TestDumpDeniedClassOnlyDoesNotNameADatabase(t *testing.T) {
	message := dumpDenied().Error()
	if strings.Contains(message, "databases the dump names") {
		t.Errorf("the class-only denial %q still speaks of the databases the dump names", message)
	}
	if !strings.Contains(message, "reads on any database") {
		t.Errorf("the class-only denial %q does not say the user reads on no database", message)
	}
	if !strings.Contains(message, "'grant role reader@* to <user>'") {
		t.Errorf("the class-only denial %q does not name grant role reader@* to <user>", message)
	}
	if strings.Contains(message, "<database>") {
		t.Errorf("the class-only denial %q still names a database placeholder", message)
	}
}
