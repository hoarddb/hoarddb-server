package authscram_test

import (
	"runtime"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// TestDeriveGivesTheSameKeysAtOneCPUAndFour: a credential made on a client with four CPUs (the
// driver's work factor has four lanes) must verify on a node that sees one. Argon2id runs its
// lanes as goroutines, so the lane count, not GOMAXPROCS, decides the bytes.
func TestDeriveGivesTheSameKeysAtOneCPUAndFour(t *testing.T) {
	params := authscram.Params{Iterations: 3, MemoryKiB: 64 * 1024, Parallelism: 4}
	salt := []byte("0123456789abcdef")
	derive := func(procs int) authscram.Keys {
		previous := runtime.GOMAXPROCS(procs)
		defer runtime.GOMAXPROCS(previous)
		keys, err := authscram.Derive([]byte("correct-horse-battery"), salt, params)
		if err != nil {
			t.Fatalf("derive at GOMAXPROCS=%d: %v", procs, err)
		}
		return keys
	}
	atFour, atOne := derive(4), derive(1)
	if atFour.StoredKey != atOne.StoredKey || atFour.ServerKey != atOne.ServerKey {
		t.Fatal("the stored and server keys differ between GOMAXPROCS=4 and GOMAXPROCS=1")
	}
}
