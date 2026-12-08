package cli

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/server"
)

// These are C2's live acceptance tests: they read what the server logged about the dump's own
// connections. The server writes one "client connect" record per connection (server/dispatch.go),
// with the name the client sends at AUTH: "ringclient" today, "hoarddb-go" after C2. That is the
// only observation that tells the two clients apart, because the wire is otherwise the same.
//
// They start a server and a three-member cluster, so they run on a test VM:
//   scripts/vm-run.sh --heavy -- go test -race -count=1 -run 'TestTheDumpReadsThroughTheGoDriver|TestTheDumpLogsInAsTheDriverOncePerMember' ./cli

// driverClientName is the name the hoarddb-go driver sends in its AUTH request
// (ring/client.go:clientName); ringclient sends "ringclient" (ringclient/client.go:clientName).
const driverClientName = "hoarddb-go"

// ringLoginLog is a slog.Handler that keeps the client name of every "client connect" record, so
// a test can say which client opened a server's connections. Safe for concurrent use: the server
// handles requests on many goroutines.
type ringLoginLog struct {
	mu       sync.Mutex
	connects []string
}

// Enabled accepts every level: the records read are Info.
func (l *ringLoginLog) Enabled(context.Context, slog.Level) bool { return true }

// Handle records the client name of a "client connect" record and drops every other record.
func (l *ringLoginLog) Handle(_ context.Context, record slog.Record) error {
	if record.Message != "client connect" {
		return nil
	}
	client := ""
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "client" {
			client = attr.Value.String()
			return false
		}
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connects = append(l.connects, client)
	return nil
}

// WithAttrs returns the handler unchanged: the attributes of a record are read where they are set.
func (l *ringLoginLog) WithAttrs([]slog.Attr) slog.Handler { return l }

// WithGroup returns the handler unchanged, for the same reason.
func (l *ringLoginLog) WithGroup(string) slog.Handler { return l }

// clientNames is every client name the server logged at a login, in order.
func (l *ringLoginLog) clientNames() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.connects...)
}

// reset forgets the logins recorded so far, so a test counts only the run it is about.
func (l *ringLoginLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connects = nil
}

// hasLogin reports whether any login was recorded, so a test can poll for the last connection
// of a run with a deadline instead of sleeping a fixed time (agent-workflow forbids fixed sleeps
// in cluster tests).
func (l *ringLoginLog) hasLogin() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.connects) > 0
}

// startRingTestServiceLogged is startRingTestService with the service's logger taken from the
// caller, which is how these tests read what a run made connect.
func startRingTestServiceLogged(t *testing.T, logger *slog.Logger) (string, *server.Service) {
	t.Helper()
	addr, err := reserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.TCP.Listen = addr
	service, err := server.NewService(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.SeedRootUser("root", "live-test-password"); err != nil {
		t.Fatal(err)
	}
	if err := service.Start(); err != nil {
		t.Fatalf("starting the ring test host at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = service.Stop() })
	return addr, service
}

// TestTheDumpReadsThroughTheGoDriver: one node, one dump, and every connection the run opened
// logs in as github.com/hoarddb/hoarddb-go/ring. Fails today: the dump dials ringclient, and the
// server logs client=ring.
func TestTheDumpReadsThroughTheGoDriver(t *testing.T) {
	log := &ringLoginLog{}
	addr, _ := startRingTestServiceLogged(t, slog.New(log))

	seeder := ringDriverDial(t, addr, "root", "live-test-password", 30*time.Second)
	defer func() { _ = seeder.Close() }()
	dumpTestDatabase(t, seeder, "app")
	// The seeding client logs in too, and it is not the run under test.
	log.reset()

	outPath := filepath.Join(t.TempDir(), "driver.hoarddump")
	code, stdout, stderr := dumpOnHost(t, addr, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	if _, err := verifyDump(outPath); err != nil {
		t.Fatalf("the dump does not verify: %v", err)
	}

	names := log.clientNames()
	if len(names) == 0 {
		t.Fatalf("the server logged no login for the dump, so this test cannot say which client read it")
	}
	for _, name := range names {
		if name != driverClientName {
			t.Errorf("the dump logged in as %q; want every connection of the run to say %q (the hoarddb-go driver), and the run made %d connections",
				name, driverClientName, len(names))
		}
	}
}

// TestTheDumpLogsInAsTheDriverOncePerMember: three advertised members and --parallel 8, so the
// driver routes keyed store reads straight to the owner. Every member logs the run in as the
// driver, and no member sees more than two connections from it: the entry's home link and the
// walk's own client (ringDumpMemberOptions pins PoolSize to 1). The file holds every seeded
// entity and element once.
//
// Fails today: every login says ring. It also fails a port that leaves Options.PoolSize at
// its default of 8: the member holding the page being read at --parallel 8 logs up to nine
// connections.
func TestTheDumpLogsInAsTheDriverOncePerMember(t *testing.T) {
	logs := map[string]*ringLoginLog{}
	nodes := startDumpCluster(t, dumpClusterOptions{
		advertise: true,
		logger: func(id string) *slog.Logger {
			log := &ringLoginLog{}
			logs[id] = log
			return slog.New(log)
		},
	})
	expect := seedDumpCluster(t, nodes)
	// The seeding clients logged in to every member, and they are not the run under test.
	for _, log := range logs {
		log.reset()
	}

	outPath := filepath.Join(t.TempDir(), "cluster.hoarddump")
	code, stdout, stderr := dumpThroughMember(t, nodes[0].driver, "--out", outPath, "--parallel", "8")
	if code != ExitOK {
		t.Fatalf("dump of three members at --parallel 8: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	contents := readDumpClusterContents(t, outPath)
	requireDumpHoldsCluster(t, "the dump of three advertised members", expect, contents)

	// The dump's own connections may land after the command returns (a pool closes on Close),
	// so wait for each member's first login with a deadline: a fixed sleep either flakes on a
	// slow VM or hides a member the run never reached until the count assertion.
	deadline := time.Now().Add(10 * time.Second)
	for _, node := range nodes {
		log, known := logs[node.id]
		if !known {
			continue
		}
		for !log.hasLogin() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
	}
	for _, node := range nodes {
		log, known := logs[node.id]
		if !known {
			t.Fatalf("%s: the test cluster was started without this member's log", node.id)
		}
		names := log.clientNames()
		if len(names) == 0 {
			t.Errorf("%s logged no login for the dump, and the dump reads every member", node.id)
			continue
		}
		for _, name := range names {
			if name != driverClientName {
				t.Errorf("%s logged the dump in as %q; want %q", node.id, name, driverClientName)
			}
		}
		if len(names) > 2 {
			t.Errorf("%s handled %d connections from the dump, want at most 2 (the entry's home link and the walk's own client): Options.PoolSize must stay 1 for a dump",
				node.id, len(names))
		}
	}
}
