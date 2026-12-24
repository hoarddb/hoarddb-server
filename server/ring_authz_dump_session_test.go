package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// dumpSessionCluster forms a three-voter cluster holding two RF 1 databases, each with one
// bucket, so a dump_open can be scoped to either database.
func dumpSessionCluster(t *testing.T) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true})
	leader := c.AwaitLeader(10 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	for _, database := range []string{"app", "other"} {
		if _, err := c.Node(leader).CreateDatabaseRF(ctx, database, 1); err != nil {
			t.Fatalf("creating database %q: %v", database, err)
		}
	}
	c.AwaitConverged(10 * time.Second)
	for _, database := range []string{"app", "other"} {
		if _, err := c.Node(leader).CreateBucket(ctx, database, "B", wire.Field{Name: "name", Type: "string"}); err != nil {
			t.Fatalf("creating a bucket in %q: %v", database, err)
		}
	}
	c.AwaitLeases(30 * time.Second)
	return c
}

// dumpSessionHandler builds a ring handler for node over authz.
func dumpSessionHandler(t *testing.T, node *wire.Node, authz wire.RingAuthorizer) transport.RequestHandler {
	t.Helper()
	handler, err := wire.NewRingHandler(node, func(context.Context, *transport.Frame) (*transport.Frame, error) {
		return nil, errors.New("unexpected non-ring frame in a dump session test")
	}, authz)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

// dumpSessionCtx is a context carrying an authenticated session with grants.
func dumpSessionCtx(t *testing.T, grants ...transport.ScopedGrant) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	sess := &transport.Session{}
	sess.SetIdentity(transport.Identity{Username: "ada", Grants: grants})
	return transport.WithSession(ctx, sess)
}

// dumpSessionSend sends one RING_ADMIN request through handler and returns its reply or refusal.
func dumpSessionSend(t *testing.T, handler transport.RequestHandler, ctx context.Context, request wire.RingAdminRequest) (wire.RingAdminReply, *wire.RingError) {
	t.Helper()
	payload, err := wire.EncodeRingAdmin(request)
	if err != nil {
		t.Fatalf("encoding %s: %v", request.Cmd, err)
	}
	frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0xD1, 0x04}, payload))
	if err != nil {
		t.Fatalf("sending %s: %v", request.Cmd, err)
	}
	if frame.Opcode == transport.OpError {
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			t.Fatalf("decoding the %s refusal: %v", request.Cmd, err)
		}
		return wire.RingAdminReply{}, &refusal
	}
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("%s answered %s, want a reply or an error", request.Cmd, frame.Opcode)
	}
	reply, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil {
		t.Fatalf("decoding the %s reply: %v", request.Cmd, err)
	}
	return reply, nil
}

// dumpLogRecord is one captured slog record with its attributes flattened to strings.
type dumpLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

// dumpLogCapture collects slog records until the test ends.
type dumpLogCapture struct {
	mu      sync.Mutex
	records []dumpLogRecord
}

type dumpLogHandler struct{ capture *dumpLogCapture }

func (h dumpLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h dumpLogHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := map[string]string{}
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = fmt.Sprint(attr.Value.Any())
		return true
	})
	h.capture.mu.Lock()
	h.capture.records = append(h.capture.records, dumpLogRecord{level: record.Level, msg: record.Message, attrs: attrs})
	h.capture.mu.Unlock()
	return nil
}

func (h dumpLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h dumpLogHandler) WithGroup(string) slog.Handler      { return h }

// captureDumpLogs routes slog to a capture until the test ends.
func captureDumpLogs(t *testing.T) *dumpLogCapture {
	t.Helper()
	capture := &dumpLogCapture{}
	previous := slog.Default()
	slog.SetDefault(slog.New(dumpLogHandler{capture: capture}))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return capture
}

func (c *dumpLogCapture) matching(msg string) []dumpLogRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []dumpLogRecord
	for _, record := range c.records {
		if record.msg == msg {
			found = append(found, record)
		}
	}
	return found
}

// TestDumpOpenAuthorizesEachNamedDatabase: a reader on app naming other is refused
// PERMISSION_DENIED before any member pins, and a reader on app naming no database gets a pin
// scoped to app only.
func TestDumpOpenAuthorizesEachNamedDatabase(t *testing.T) {
	c := dumpSessionCluster(t)
	authz := newTestServer(t).RingAuthorizer()
	handler := dumpSessionHandler(t, c.Node("n1"), authz)
	readerCtx := dumpSessionCtx(t, transport.ScopedGrant{Role: roleReader, DB: "app"})

	if _, refusal := dumpSessionSend(t, handler, readerCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"other"}}); refusal == nil {
		t.Fatal("dump_open naming other for a reader of app was answered; want PERMISSION_DENIED")
	} else if refusal.Code != cluster.CodePermissionDenied {
		t.Errorf("dump_open naming other answered %s: %s, want PERMISSION_DENIED", refusal.Code, refusal.Message)
	}
	for _, id := range c.Running() {
		if open := c.Node(id).DumpSnapshotStats().Open; open != 0 {
			t.Errorf("after the refused open node %s holds %d pins, want 0", id, open)
		}
	}

	captured := captureDumpLogs(t)
	reply, refusal := dumpSessionSend(t, handler, readerCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen})
	if refusal != nil {
		t.Fatalf("dump_open with no database names for a reader of app was refused %s: %s", refusal.Code, refusal.Message)
	}
	if reply.Nodes != 3 || len(reply.Snapshot) != 16 {
		t.Fatalf("dump_open with no database names answered nodes %d and snapshot of %d bytes, want 3 and 16", reply.Nodes, len(reply.Snapshot))
	}
	for _, id := range c.Running() {
		if open := c.Node(id).DumpSnapshotStats().Open; open != 1 {
			t.Errorf("after the open node %s holds %d pins, want 1", id, open)
		}
	}
	opened := captured.matching("dump snapshot opened")
	if len(opened) != 3 {
		t.Fatalf("dump_open logged %d opened lines, want 3 (one per member)", len(opened))
	}
	for _, record := range opened {
		if got := record.attrs["databases"]; got != "1" {
			t.Errorf("a dump snapshot opened for %s databases, want only app (1)", got)
		}
	}
}

// TestDumpOpenNamesMissingDatabaseAsNotFound: a wildcard reader may read every database, so a
// named database that does not exist is refused with the database-not-found text and its fix.
func TestDumpOpenNamesMissingDatabaseAsNotFound(t *testing.T) {
	c := dumpSessionCluster(t)
	authz := newTestServer(t).RingAuthorizer()
	handler := dumpSessionHandler(t, c.Node("n1"), authz)
	wildcardCtx := dumpSessionCtx(t, transport.ScopedGrant{Role: roleReader, DB: "*"})
	_, refusal := dumpSessionSend(t, handler, wildcardCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"missing"}})
	if refusal == nil {
		t.Fatal("dump_open naming the missing database was answered; want NOT_FOUND")
	}
	if refusal.Code != cluster.CodeNotFound {
		t.Errorf("dump_open naming the missing database answered %s: %s, want NOT_FOUND", refusal.Code, refusal.Message)
	}
	for _, want := range []string{`database "missing" not found`, "show databases"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q does not name %q", refusal.Message, want)
		}
	}
	if strings.Contains(refusal.Message, "grant role") {
		t.Errorf("the refusal %q sends the reader to a grant on a database that does not exist", refusal.Message)
	}
	scopedCtx := dumpSessionCtx(t, transport.ScopedGrant{Role: roleReader, DB: "app"})
	_, scopedMissing := dumpSessionSend(t, handler, scopedCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"missing"}})
	if scopedMissing == nil || scopedMissing.Code != cluster.CodePermissionDenied {
		t.Errorf("dump_open naming a missing database from a reader on app answered %v, want PERMISSION_DENIED so that existence does not leak", scopedMissing)
	}
	for _, id := range c.Running() {
		if open := c.Node(id).DumpSnapshotStats().Open; open != 0 {
			t.Errorf("after the refused open node %s holds %d pins, want 0", id, open)
		}
	}
}

// TestDumpOpenScopedReaderGetsOneAnswerForUngrantedAndMissing: a reader on app asking for an
// existing database it cannot read and for a database that does not exist gets the same code
// and text, so dump_open cannot be used to learn which database names exist.
func TestDumpOpenScopedReaderGetsOneAnswerForUngrantedAndMissing(t *testing.T) {
	c := dumpSessionCluster(t)
	authz := newTestServer(t).RingAuthorizer()
	handler := dumpSessionHandler(t, c.Node("n1"), authz)
	readerCtx := dumpSessionCtx(t, transport.ScopedGrant{Role: roleReader, DB: "app"})
	_, existing := dumpSessionSend(t, handler, readerCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"other"}})
	_, missing := dumpSessionSend(t, handler, readerCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen, Databases: []string{"missing"}})
	if existing == nil || missing == nil {
		t.Fatalf("dump_open for an ungranted database answered existing=%v missing=%v; want both refused", existing, missing)
	}
	if existing.Code != missing.Code || existing.Message != missing.Message {
		t.Errorf("dump_open for an existing ungranted database answered %s %q; for a missing database %s %q; want the same one answer so existence does not leak",
			existing.Code, existing.Message, missing.Code, missing.Message)
	}
	for _, id := range c.Running() {
		if open := c.Node(id).DumpSnapshotStats().Open; open != 0 {
			t.Errorf("after the refused opens node %s holds %d pins, want 0", id, open)
		}
	}
}
