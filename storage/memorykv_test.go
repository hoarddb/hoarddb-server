package storage

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4/options"
)

func TestOpenMemoryKVRoundTripsAndKeepsNoFiles(t *testing.T) {
	workDir := t.TempDir()
	t.Chdir(workDir)
	kv, err := OpenMemoryKV(BadgerTuning{MemTableMB: 32}, 0)
	if err != nil {
		t.Fatalf("OpenMemoryKV: %v", err)
	}
	batch := kv.NewBatch()
	if err := batch.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("Commit with sync: %v", err)
	}
	if err := kv.Sync(); err != nil {
		t.Fatalf("Sync of a memory store must succeed with nothing to flush: %v", err)
	}
	snapshot := kv.NewSnapshot()
	got, err := snapshot.Get([]byte("k"))
	snapshot.Discard()
	if err != nil || string(got) != "v" {
		t.Fatalf("Get = %q, %v, want v", got, err)
	}
	if err := kv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err := os.ReadDir(workDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("the working directory holds %d entries after a memory store ran (%v), want none", len(entries), err)
	}
}

func TestMemoryKVFillRisesWithWrites(t *testing.T) {
	kv, err := OpenMemoryKV(BadgerTuning{MemTableMB: 32}, 7<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the memory store: %v", err)
		}
	})
	usedBefore, capBytes := kv.Fill()
	if capBytes != 7<<20 {
		t.Fatalf("cap = %d, want %d", capBytes, 7<<20)
	}
	value := make([]byte, 4096)
	batch := kv.NewBatch()
	for i := 0; i < 100; i++ {
		if err := batch.Set([]byte(fmt.Sprintf("key-%03d", i)), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
	if usedAfter, _ := kv.Fill(); usedAfter-usedBefore < 100*1024 {
		t.Fatalf("used went from %d to %d after 400 KiB written", usedBefore, usedAfter)
	}
	if kv.UsedBytes() <= usedBefore {
		t.Fatal("UsedBytes does not agree with Fill")
	}
}

// The disk caches are off-heap, so only the options can show a break of the no-cache rule.
func TestOpenMemoryKVHasNoCaches(t *testing.T) {
	kv, err := OpenMemoryKV(BadgerTuning{MemTableMB: 32}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the memory store: %v", err)
		}
	})
	opts := kv.db.Opts()
	if !opts.InMemory || opts.BlockCacheSize != 0 || opts.IndexCacheSize != 0 || opts.Compression != options.None {
		t.Fatalf("options InMemory=%v block=%d index=%d compression=%v, want in memory, no caches, no compression",
			opts.InMemory, opts.BlockCacheSize, opts.IndexCacheSize, opts.Compression)
	}
}

func TestNilDirGuardChecksNothing(t *testing.T) {
	var guard *dirGuard
	if err := guard.check(); err != nil {
		t.Fatalf("check on a nil guard = %v", err)
	}
	if err := guard.checkNow(); err != nil {
		t.Fatalf("checkNow on a nil guard = %v", err)
	}
}

// residentBytes is the process's resident set, which sees Badger's off-heap caches; HeapInuse cannot.
func residentBytes(t *testing.T) int64 {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		t.Skip("resident-set measure is Linux only")
	}
	fields := strings.Fields(string(raw))
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		t.Fatalf("reading /proc/self/statm: %v", err)
	}
	return pages * int64(os.Getpagesize())
}

// idleMemoryStoreChildEnv marks the fresh test process that measures an idle memory store's cost,
// so tests that ran before it in the parent process cannot skew the reading.
const idleMemoryStoreChildEnv = "HOARDDB_IDLE_MEMORY_STORE_TEST_CHILD"

// TestIdleMemoryStoreCostsLittle: an idle memory store costs under 8 MiB. It measures in a
// fresh test process: the resident set of an opened idle store is a property of opening one,
// not of the heap left behind by whatever tests ran earlier in the same process.
func TestIdleMemoryStoreCostsLittle(t *testing.T) {
	if os.Getenv(idleMemoryStoreChildEnv) != "1" {
		if _, err := os.ReadFile("/proc/self/statm"); err != nil {
			t.Skip("resident-set measure is Linux only")
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestIdleMemoryStoreCostsLittle$", "-test.v")
		cmd.Env = append(os.Environ(), idleMemoryStoreChildEnv+"=1")
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("an idle memory store failed the 8 MiB resident-set criterion in a fresh process: %v\n%s", err, output)
		}
		t.Logf("%s", output)
		return
	}
	runtime.GC()
	debug.FreeOSMemory()
	before := residentBytes(t)
	kv, err := OpenMemoryKV(BadgerTuning{MemTableMB: 32}, 0)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	debug.FreeOSMemory()
	growth := residentBytes(t) - before
	if err := kv.Close(); err != nil {
		t.Fatalf("closing the memory store: %v", err)
	}
	t.Logf("idle resident growth of an opened memory store: %d bytes (%.2f MiB)", growth, float64(growth)/(1<<20))
	if growth >= 8<<20 {
		t.Fatalf("an idle memory store grew the resident set by %d bytes, the kill criterion is 8 MiB", growth)
	}
}
