package wire

import (
	"runtime"
	"testing"
)

// TestAuditFix07ScalarSetDecodeDoesNotPreallocateForUnsentEntries: a scalar set whose
// two-byte count is far larger than the bytes that follow must be refused without the
// decoder sizing a map for entries that are not there.
func TestAuditFix07ScalarSetDecodeDoesNotPreallocateForUnsentEntries(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := DecodeScalarSet([]byte{0xff, 0xff})
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("DecodeScalarSet accepted a scalar set with no entries")
	}
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated > 64<<10 {
		t.Fatalf("DecodeScalarSet of a 2-byte scalar set allocated %d bytes, want under 64 KiB", allocated)
	}
}
