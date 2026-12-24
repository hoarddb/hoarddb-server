package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

// blockingRepairOutput pauses RepairRingLog when it writes the discarded
// listing, while the repair still holds the log lock.
type blockingRepairOutput struct {
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	freeOnce  sync.Once
}

func (w *blockingRepairOutput) Write(p []byte) (int, error) {
	w.enterOnce.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

func (w *blockingRepairOutput) unblock() {
	w.freeOnce.Do(func() { close(w.release) })
}

// TestRepairLogRefusesWhileTheNodeRuns: a started node holds the log directory
// lock, so RepairRingLog refuses before touching the log; a node started while
// RepairRingLog holds that lock fails its open; a refused open, Close and
// CloseAbruptly all release the lock; and a missing log directory and a lock
// that cannot be taken are separate refusals. Break: drop the LockLogDirectory
// check in RepairRingLog, or keep the log lock when OpenWALWithOptions
// refuses.
func TestRepairLogRefusesWhileTheNodeRuns(t *testing.T) {
	t.Run("a started node is refused by the log lock", func(t *testing.T) {
		tr := oneNode(t, nil)
		cfg := tr.nodes["node-a"].cfg
		ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)

		var out bytes.Buffer
		err := RepairRingLog(cfg, "wal_00001.log:0", &out)
		if err == nil {
			t.Fatal("RepairRingLog ran on a running node's directory")
		}
		want := fmt.Sprintf("a hoardDB node is running on %s (it holds the lock on %s). Stop that hoarddb-server process, then run the same command again: hoarddb-server -repair-log wal_00001.log:0", ringDir, filepath.Join(ringDir, ringLogDirName))
		if err.Error() != want {
			t.Fatalf("RepairRingLog error = %q, want %q", err.Error(), want)
		}
		if out.Len() != 0 {
			t.Errorf("the refused repair wrote output: %q", out.String())
		}
		matches, globErr := filepath.Glob(filepath.Join(ringDir, "wal-repair-*"))
		if globErr != nil {
			t.Fatalf("globbing for repair aside directories: %v", globErr)
		}
		if len(matches) != 0 {
			t.Errorf("the refused repair created aside directories %v", matches)
		}
	})

	t.Run("a node started while the repair holds the log lock fails its open", func(t *testing.T) {
		tr := oneNode(t, nil)
		cfg := tr.nodes["node-a"].cfg
		tr.stop("node-a")
		segment, offset := damageServerRepairTestLog(t, cfg.Storage.DataDir)

		writer := &blockingRepairOutput{entered: make(chan struct{}), release: make(chan struct{})}
		t.Cleanup(writer.unblock)
		repaired := make(chan error, 1)
		go func() {
			repaired <- RepairRingLog(cfg, fmt.Sprintf("%s:%d", segment, offset), writer)
		}()

		select {
		case <-writer.entered:
		case <-time.After(30 * time.Second):
			t.Fatal("RepairRingLog did not reach its listing within 30s")
		}

		srv := tr.build("node-a", rootTestPassword)
		err := srv.Start()
		if err == nil {
			_ = srv.Stop()
			t.Fatal("a node started while RepairRingLog held the log lock")
		}
		if strings.Contains(err.Error(), "Badger") {
			t.Errorf("the node failed on the store lock, not the log lock the repair holds: %v", err)
		}
		if !strings.Contains(err.Error(), ringLogDirName) || !strings.Contains(err.Error(), "lock") {
			t.Errorf("the node failed without naming the locked log directory: %v", err)
		}

		writer.unblock()
		select {
		case repairErr := <-repaired:
			if repairErr != nil {
				t.Fatalf("RepairRingLog: %v", repairErr)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("RepairRingLog did not finish after the output was released")
		}
	})

	t.Run("a refused open releases the log lock", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)
		walDir := filepath.Join(ringDir, ringLogDirName)
		seed, err := wire.OpenNode(context.Background(), wire.NodeConfig{Dir: ringDir})
		if err != nil {
			t.Fatalf("opening the node to create the ring directory: %v", err)
		}
		if err := seed.Close(); err != nil {
			t.Fatalf("closing the node that created the ring directory: %v", err)
		}
		segment, offset := damageServerRepairTestLogInDir(t, walDir)

		node, err := wire.OpenNode(context.Background(), wire.NodeConfig{Dir: ringDir})
		if err == nil {
			_ = node.Close()
			t.Fatal("the node opened on a damaged middle log entry")
		}
		var damaged *storage.WALDamagedError
		if !errors.As(err, &damaged) {
			t.Fatalf("OpenNode error = %v (%T), want a refusal wrapping *storage.WALDamagedError", err, err)
		}
		if damaged.Segment != segment || damaged.Offset != offset {
			t.Fatalf("OpenNode refused %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segment, offset)
		}

		var out bytes.Buffer
		if err := RepairRingLog(cfg, fmt.Sprintf("%s:%d", segment, offset), &out); err != nil {
			t.Fatalf("RepairRingLog after a refused open in the same process: %v", err)
		}
		if !strings.Contains(out.String(), "repair-log: cut") {
			t.Errorf("the repair wrote %q, want the cut summary", out.String())
		}
	})

	t.Run("Close and CloseAbruptly release the log lock", func(t *testing.T) {
		for _, mode := range []struct {
			name  string
			close func(*wire.Node) error
		}{
			{"Close", func(n *wire.Node) error { return n.Close() }},
			{"CloseAbruptly", func(n *wire.Node) error { return n.CloseAbruptly() }},
		} {
			t.Run(mode.name, func(t *testing.T) {
				cfg := config.DefaultConfig()
				cfg.Storage.DataDir = t.TempDir()
				ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)
				node, err := wire.OpenNode(context.Background(), wire.NodeConfig{Dir: ringDir})
				if err != nil {
					t.Fatalf("opening the node: %v", err)
				}
				if err := mode.close(node); err != nil {
					t.Fatalf("%s: %v", mode.name, err)
				}
				var out bytes.Buffer
				if err := RepairRingLog(cfg, "wal_00001.log:24", &out); err != nil {
					t.Fatalf("RepairRingLog after %s: %v", mode.name, err)
				}
			})
		}
	})

	t.Run("a log directory that cannot be locked has its own refusal", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		walDir := filepath.Join(cfg.Storage.DataDir, ringDirName, ringLogDirName)
		if err := os.MkdirAll(walDir, 0o700); err != nil {
			t.Fatalf("creating the log directory: %v", err)
		}
		if err := os.Chmod(walDir, 0); err != nil {
			t.Fatalf("removing permissions from the log directory: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(walDir, 0o700) })

		var out bytes.Buffer
		err := RepairRingLog(cfg, "wal_00001.log:0", &out)
		if err == nil {
			t.Fatal("RepairRingLog locked a log directory without permission")
		}
		for _, want := range []string{
			"cannot lock " + walDir,
			"Run -repair-log as the user that runs the node",
			"hoarddb-server -repair-log wal_00001.log:0",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("permission refusal %q lacks %q", err.Error(), want)
			}
		}
	})

	t.Run("a missing log directory is refused by name", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)
		if err := os.MkdirAll(ringDir, 0o700); err != nil {
			t.Fatalf("creating the ring directory: %v", err)
		}
		var out bytes.Buffer
		err := RepairRingLog(cfg, "wal_00001.log:0", &out)
		if err == nil {
			t.Fatal("RepairRingLog ran with no wal directory")
		}
		want := fmt.Sprintf("%s has no wal directory, so there is no log to repair; nothing was changed. If the directory was moved, put it back and run the same command again: hoarddb-server -repair-log wal_00001.log:0", ringDir)
		if err.Error() != want {
			t.Fatalf("RepairRingLog error = %q, want %q", err.Error(), want)
		}
	})
}

// TestRepairLogWorksWhenTheStoreDirectoryIsMissing: the first-start state
// prints the repair command with a missing store directory, and the repair
// runs without creating the store; the node then starts and rebuilds its
// store from the repaired log. Break: lock the store directory in
// RepairRingLog (opening it fails with no such file or directory).
func TestRepairLogWorksWhenTheStoreDirectoryIsMissing(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)
	ctx := context.Background()

	node, err := wire.OpenNode(ctx, wire.NodeConfig{Dir: ringDir})
	if err != nil {
		t.Fatalf("opening the node: %v", err)
	}
	if _, err := node.CreateDatabase(ctx, "app"); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	if _, err := node.CreateBucket(ctx, "app", "User", wire.Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("u%d", i)
		if _, err := node.Insert(ctx, "app", "User", bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: id}}); err != nil {
			t.Fatalf("inserting %s: %v", id, err)
		}
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
	segment, offset := damageServerActiveWALMiddle(t, filepath.Join(ringDir, ringLogDirName))

	storeDir := filepath.Join(ringDir, ringStoreDirName)
	if err := os.Rename(storeDir, filepath.Join(t.TempDir(), "badger")); err != nil {
		t.Fatalf("moving the store aside: %v", err)
	}

	var out bytes.Buffer
	if err := RepairRingLog(cfg, fmt.Sprintf("%s:%d", segment, offset), &out); err != nil {
		t.Fatalf("RepairRingLog with the store directory missing: %v", err)
	}
	if !strings.Contains(out.String(), "repair-log: cut") {
		t.Errorf("the repair wrote %q, want the cut summary", out.String())
	}
	if _, statErr := os.Stat(storeDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the repair created the store directory (%v)", statErr)
	}

	rebuilt, err := wire.OpenNode(ctx, wire.NodeConfig{Dir: ringDir})
	if err != nil {
		t.Fatalf("the node did not start on the repaired log with a missing store: %v", err)
	}
	if err := rebuilt.Close(); err != nil {
		t.Fatalf("closing the rebuilt node: %v", err)
	}
}

// damageServerRepairTestLog appends whole ring-shaped entries to the stopped
// node's active log segment, then flips one byte inside a middle entry so whole
// frames follow the damage.
func damageServerRepairTestLog(t *testing.T, dataDir string) (string, int64) {
	t.Helper()
	return damageServerRepairTestLogInDir(t, filepath.Join(dataDir, ringDirName, ringLogDirName))
}

func damageServerRepairTestLogInDir(t *testing.T, walDir string) (string, int64) {
	t.Helper()
	wal, err := storage.OpenWAL(walDir, nil)
	if err != nil {
		t.Fatalf("opening the node log to add entries: %v", err)
	}
	for i := 0; i < 6; i++ {
		if _, err := wal.Append("", 1, storage.PositionKey(7, 2, storage.LogPosition{Epoch: 1, Seq: uint64(100 + i)}), bytes.Repeat([]byte("v"), 64)); err != nil {
			_ = wal.Close()
			t.Fatalf("appending entry %d to the node log: %v", i, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("closing the node log after adding entries: %v", err)
	}
	return damageServerActiveWALMiddle(t, walDir)
}

// damageServerActiveWALMiddle damages a middle entry of the highest plain WAL
// segment, leaving whole entries after it, and returns the segment name and
// the damaged offset.
func damageServerActiveWALMiddle(t *testing.T, walDir string) (string, int64) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(walDir, "wal_*.log"))
	if err != nil {
		t.Fatalf("listing the node's WAL segments: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("no WAL segment under %s", walDir)
	}
	sort.Strings(matches)
	path := matches[len(matches)-1]
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if !storage.IsPlainWALSegmentHeader(raw) {
		t.Fatalf("SCENARIO NOT REACHED: %s is not a plain segment with a header", path)
	}
	offsets := serverRepairPlainEntryOffsets(raw)
	if len(offsets) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: %s holds %d entries, want a middle one with a whole entry after it", path, len(offsets))
	}
	index := len(offsets) - 2
	for index >= 1 && (offsets[index]+20 >= offsets[index+1] || offsets[index]+20 >= len(raw)) {
		index--
	}
	if index < 1 {
		t.Fatalf("SCENARIO NOT REACHED: no middle entry of %s is long enough to damage at +20", path)
	}
	damaged := append([]byte(nil), raw...)
	damaged[offsets[index]+20] ^= 0xff
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatalf("writing the damaged segment %s: %v", path, err)
	}
	return filepath.Base(path), int64(offsets[index])
}

// serverRepairPlainEntryOffsets walks the plain frames of raw and
// returns each entry's offset.
func serverRepairPlainEntryOffsets(raw []byte) []int {
	var offsets []int
	pos := 24
	if raw[6]&0x04 != 0 { // segment format 3
		pos = storage.WALSegmentHeaderLen
	}
	for pos+8 <= len(raw) {
		length := int(uint32(binary.BigEndian.Uint64(raw[pos:])))
		if length == 0 || pos+8+length > len(raw) {
			break
		}
		offsets = append(offsets, pos)
		pos += 8 + length
	}
	return offsets
}
