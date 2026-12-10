package cli

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"
)

// This is C3's live acceptance leg: it reads what the server logged about the restore's and the
// ingest's own connections. The server writes one "client connect" record per connection
// (server/dispatch.go) with the name the client sent at AUTH, which is the only observation
// that tells the two clients apart (the wire is otherwise the same).
//
// It starts one server, so it runs on a test VM with the rest of the live set:
//   scripts/vm-run.sh --heavy -- go test -race -count=1 -run '^TestTheRestoreAndIngestWriteThroughTheGoDriver$' ./cli

// TestTheRestoreAndIngestWriteThroughTheGoDriver: one node, a dump of a seeded database, a
// restore of it into a second node, and an ingest into a third bucket. Every connection the two
// runs opened logs in as github.com/hoarddb/hoarddb-go/ring. Fails on this build: both verbs
// dial the older client, and the server logs it.
func TestTheRestoreAndIngestWriteThroughTheGoDriver(t *testing.T) {
	log := &ringLoginLog{}
	sourceAddr, _ := startRingTestServiceWith(t, reserveLoopbackPort, slog.New(log))
	seeder := ringDriverDial(t, sourceAddr, "root", "live-test-password", 30*time.Second)
	defer func() { _ = seeder.Close() }()
	dumpTestDatabase(t, seeder, "app")

	path := filepath.Join(t.TempDir(), "c3.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, sourceAddr, "--out", path); code != ExitOK {
		t.Fatalf("dump: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}

	targetAddr, _ := startRingTestServiceWith(t, reserveLoopbackPort, slog.New(log))
	// The seeding and dumping clients logged in too, and they are not the runs under test.
	log.reset()

	if code, stdout, stderr := restoreOnHost(t, targetAddr, path); code != ExitOK {
		t.Fatalf("restore: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	requireDriverLogins(t, "restore", log.clientNames())

	log.reset()
	docs := writeTextFile(t, "c3.jsonl", "{\"_id\":\"ada\",\"Name\":\"ada\"}\n{\"_id\":\"grace\",\"Name\":\"grace\"}\n")
	if code, stdout, stderr := ingestOnHost(t, targetAddr, docs, "--into", "app.C3Doc"); code != ExitOK {
		t.Fatalf("ingest: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	requireDriverLogins(t, "ingest", log.clientNames())
}

// requireDriverLogins fails unless every connection the run made logged in as the driver. The
// number of connections is reported, not asserted: a failed link would open a second client of
// the same driver, so the count cannot tell that apart from a redial on the older client, and the
// guard for D8 is the source test in ringrestore_c3_test.go, not this leg.
func requireDriverLogins(t *testing.T, verb string, names []string) {
	t.Helper()
	if len(names) == 0 {
		t.Fatalf("the server logged no login for the %s, so this test cannot say which client ran it", verb)
	}
	t.Logf("the %s opened %d connection(s), as %q (informational: a count cannot tell a redial from a second verb)", verb, len(names), names)
	for _, name := range names {
		if name != driverClientName {
			t.Errorf("the %s logged in as %q; want every connection of the run to say %q (the hoarddb-go driver), and the run made %d connections",
				verb, name, driverClientName, len(names))
		}
	}
}
