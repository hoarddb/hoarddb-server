package server

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The log key source is the ring's: ringAtRest.LogKeys makes it, sealed under
// the node master in <ring>/keys/wal.wrapped, and loadRingAtRest reads it back
// on the next start. These tests build it that way.

// ringLogKeysIn returns the log key source of the ring directory in dataDir as
// a start would have it: the registry loadRingAtRest unwraps when the key file
// exists, and otherwise the one LogKeys creates.
func ringLogKeysIn(t *testing.T, dataDir string, nm *NodeMaster) storage.WALKeySource {
	t.Helper()
	keys, err := loadRingAtRest(encryptionTestConfig(dataDir, "on", ""), nm)
	if err != nil {
		t.Fatalf("loadRingAtRest: %v", err)
	}
	if keys == nil {
		t.Fatal("loadRingAtRest returned no keys for a mode that seals")
	}
	source, err := keys.LogKeys(filepath.Join(dataDir, ringDirName, ringLogDirName))
	if err != nil {
		t.Fatalf("LogKeys: %v", err)
	}
	return source
}

// TestWALKeySourceResolveSegmentIndex tests that a segment index is resolved to a stable 32-byte key.
func TestWALKeySourceResolveSegmentIndex(t *testing.T) {
	keySource := ringLogKeysIn(t, t.TempDir(), encryptionTestNodeMaster())

	epoch := keySource.CurrentEpoch()
	key1, err := keySource.FileKey(epoch, 5)
	if err != nil {
		t.Fatalf("FileKey(epoch=%d, segIdx=5): %v", epoch, err)
	}
	if len(key1) != 32 {
		t.Errorf("key length: got %d, want 32", len(key1))
	}

	// Same segment should give the same key
	key2, err := keySource.FileKey(epoch, 5)
	if err != nil {
		t.Fatalf("FileKey(epoch=%d, segIdx=5) second time: %v", epoch, err)
	}
	if !bytes.Equal(key1, key2) {
		t.Errorf("segment 5 was given two keys: %x then %x", key1, key2)
	}

	// Different segment should give a different key
	key3, err := keySource.FileKey(epoch, 7)
	if err != nil {
		t.Fatalf("FileKey(epoch=%d, segIdx=7): %v", epoch, err)
	}
	if len(key3) != 32 {
		t.Errorf("key3 length: got %d, want 32", len(key3))
	}
	if bytes.Equal(key1, key3) {
		t.Errorf("key for segment 7 must be different from key for segment 5, but they are identical")
	}
}

// TestWALKeySourceCurrentEpoch tests that CurrentEpoch returns the epoch ID.
func TestWALKeySourceCurrentEpoch(t *testing.T) {
	keySource := ringLogKeysIn(t, t.TempDir(), encryptionTestNodeMaster())
	if epoch := keySource.CurrentEpoch(); epoch != 1 {
		t.Errorf("CurrentEpoch: got %d, want 1", epoch)
	}
}

// TestWALKeySourceMissingEpochRefusal tests that a missing epoch is refused clearly.
func TestWALKeySourceMissingEpochRefusal(t *testing.T) {
	keySource := ringLogKeysIn(t, t.TempDir(), encryptionTestNodeMaster())

	_, err := keySource.FileKey(999, 0)
	if err == nil {
		t.Fatal("FileKey for missing epoch: expected error, got nil")
	}
	if !contains(err.Error(), "999") {
		t.Errorf("error must name the missing epoch (999), got: %s", err)
	}
}

// TestWALKeySourceLoadsExistingRegistry tests that an existing registry can be loaded.
func TestWALKeySourceLoadsExistingRegistry(t *testing.T) {
	dataDir := t.TempDir()
	nm := encryptionTestNodeMaster()

	// The first start creates the registry.
	created := ringLogKeysIn(t, dataDir, nm)
	key1, err := created.FileKey(created.CurrentEpoch(), 42)
	if err != nil {
		t.Fatalf("FileKey: %v", err)
	}

	// The second finds the key file and unwraps it.
	loaded := ringLogKeysIn(t, dataDir, nm)
	key2, err := loaded.FileKey(loaded.CurrentEpoch(), 42)
	if err != nil {
		t.Fatalf("FileKey second time: %v", err)
	}
	if !bytes.Equal(key1, key2) {
		t.Errorf("the same registry, epoch and segment gave two keys: %x then %x", key1, key2)
	}

	// And only a registry sealed under this node master opens.
	other := encryptionTestNodeMaster()
	other.bytes[0] ^= 0xff
	if _, err := loadRingAtRest(encryptionTestConfig(dataDir, "on", ""), other); err == nil {
		t.Error("the log's key registry was unwrapped under another node master")
	}
}

// TestWALKeySourceNilNodeMasterReturnsNil: a node whose mode does not seal has
// no log key source, so its log is written in the plaintext format.
func TestWALKeySourceNilNodeMasterReturnsNil(t *testing.T) {
	keys, err := loadRingAtRest(encryptionTestConfig(t.TempDir(), "off", ""), nil)
	if err != nil {
		t.Fatalf("loadRingAtRest with encryption off: expected nil error, got %v", err)
	}
	if keys != nil {
		t.Errorf("loadRingAtRest with encryption off: expected no keys, got %+v", keys)
	}
}

// TestWALKeySourceImplementsInterface tests that walKeySource implements storage.WALKeySource.
func TestWALKeySourceImplementsInterface(t *testing.T) {
	var _ storage.WALKeySource = (*walKeySource)(nil)
}

// newClusteredTestDataDir is a data directory a clustered NewService will
// accept: the WAL only exists where replication can happen, and a replicating
// node needs its cluster token before NewCluster will build.
func newClusteredTestDataDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := SaveClusterToken(dir, ClusterToken{
		Token:     "wal-wiring-test-cluster-token",
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("save cluster token: %v", err)
	}
	return dir
}
