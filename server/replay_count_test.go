package server

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// restartNodeAndWait stops a node, starts it again on the same data directory,
// and returns the replacement. Startup replays the write-ahead log before the
// node accepts a client, so anything read afterwards is post-replay.
func (tc *testCluster) restartNode(index int) *testNode {
	tc.t.Helper()

	oldCfg := tc.nodes[index].cfg
	if tc.nodes[index].client != nil {
		_ = tc.nodes[index].client.Close()
		tc.nodes[index].client = nil
	}
	if err := tc.nodes[index].server.Stop(); err != nil {
		tc.t.Fatalf("stop node %d: %v", index+1, err)
	}
	tc.nodes[index].server = nil

	restarted := tc.startNode(index, filepath.Dir(oldCfg.Storage.DataDir), tc.token)
	tc.nodes[index] = restarted
	return restarted
}

// appliedSnapshot returns a copy of the node's per-source applied positions.
func appliedSnapshot(c *Cluster) map[string]uint64 {
	c.appliedMu.Lock()
	defer c.appliedMu.Unlock()
	out := make(map[string]uint64, len(c.appliedFrom))
	for source, seq := range c.appliedFrom {
		out[source] = seq
	}
	return out
}

// newReplayTestServer builds a bare server on dataDir with its own write-ahead
// log. logger is where the replay summary lands, which is the only place the
// applied/skipped counts are observable.
func newReplayTestServer(t *testing.T, dataDir string, logger *slog.Logger) *Server {
	t.Helper()

	s := &Server{
		config: &config.Config{
			Storage: config.StorageConfig{
				DataDir:            dataDir,
				BadgerBlockCacheMB: 64,
				BadgerIndexCacheMB: 64,
			},
			Encryption: config.EncryptionConfig{Mode: "off", Keystore: "off"},
		},
		logger:      logger,
		dataStore:   &serverData{dbs: make(map[string]*inMemoryDB)},
		kv:          sharedTestNodeStore(dataDir),
		authReqSeen: make(map[string]time.Time),
		knownNodes:  make(map[string]*NodeInfo),
	}

	wal, err := storage.OpenWAL(filepath.Join(dataDir, "wal"), nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	s.wal = wal
	return s
}

// closeReplayTestServer releases the log, so a second server can open the
// same data directory. Every bucket is a view of the node's store, which the
// test's shared store outlives, so there is nothing else to release.
func closeReplayTestServer(t *testing.T, s *Server) {
	t.Helper()

	if s.wal != nil {
		if err := s.wal.Close(); err != nil {
			t.Fatalf("closing the WAL: %v", err)
		}
	}
}

// appendReplayPut records one ordinary put in the log, the way a replicated
// write does, so a restart has something to replay.
func appendReplayPut(t *testing.T, s *Server, database, bucket, key string) {
	t.Helper()

	payload, err := bson.Marshal(InsertRequest{
		Database: database,
		Bucket:   bucket,
		Key:      key,
		Data:     map[string]interface{}{"n": 1},
	})
	if err != nil {
		t.Fatalf("marshal put payload: %v", err)
	}
	if _, err := s.wal.Append(bucket, uint8(transport.OpPut), []byte(key), payload); err != nil {
		t.Fatalf("appending to the WAL: %v", err)
	}
}

// TestReplayStillCountsOrdinaryFailures keeps the halt from being over-applied.
// A bucket that is simply gone — dropped, or created later in the log — is an
// ordinary failure: replay counts it, reports it, and carries on.
func TestReplayStillCountsOrdinaryFailures(t *testing.T) {
	dataDir := t.TempDir()
	var logged bytes.Buffer
	s := newReplayTestServer(t, dataDir,
		slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer closeReplayTestServer(t, s)

	appendReplayPut(t, s, "appdb", "neverexisted", "k1")

	if err := s.replayWALOnce(context.Background()); err != nil {
		t.Fatalf("an ordinary dispatch failure must not halt replay: %v", err)
	}

	summary := logged.String()
	if !strings.Contains(summary, "skipped=1") {
		t.Errorf("the entry must be counted as skipped, got: %s", summary)
	}
	if !strings.Contains(summary, "applied=0") {
		t.Errorf("a failed entry must not be counted as applied, got: %s", summary)
	}
}
