package server

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// lockedBuffer is a slog output buffer safe for background log lines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newDumpAuthzServer builds a test server whose logger writes to logger, for the authorizer's
// recordDenial lines.
func newDumpAuthzServer(t *testing.T, logger *slog.Logger) *Server {
	t.Helper()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("loading default config: %v", err)
	}
	cfg.Storage.DataDir = t.TempDir()
	cfg.Server.ReplicationFactor = 1
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	qs, err := NewService(cfg, logger)
	if err != nil {
		t.Fatalf("creating server: %v", err)
	}
	t.Cleanup(func() {
		if err := qs.Stop(); err != nil {
			t.Errorf("stopping server: %v", err)
		}
	})
	return qs.core
}

// TestDumpOpenWithoutDatabasesRecordsNoDenials: an open without database names picks the
// databases a scoped reader can read without recording a denial for each database it cannot
// read.
func TestDumpOpenWithoutDatabasesRecordsNoDenials(t *testing.T) {
	c := dumpSessionCluster(t)
	logged := &lockedBuffer{}
	server := newDumpAuthzServer(t, slog.New(slog.NewTextHandler(logged, nil)))
	handler := dumpSessionHandler(t, c.Node("n1"), server.RingAuthorizer())
	readerCtx := dumpSessionCtx(t, transport.ScopedGrant{Role: roleReader, DB: "app"})
	before := len(logged.String())
	_, refusal := dumpSessionSend(t, handler, readerCtx, wire.RingAdminRequest{Cmd: wire.AdminDumpOpen})
	if refusal != nil {
		t.Fatalf("dump_open with no database names for a reader of app was refused %s: %s", refusal.Code, refusal.Message)
	}
	added := logged.String()[before:]
	if strings.Contains(added, "authorization denied") {
		t.Errorf("a legitimate dump_open recorded a denial for a database outside the reader's grants:\n%s", added)
	}
}
