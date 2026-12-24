//go:build linux

package hostslowness

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTask(t *testing.T, dir, thread, schedstat string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, thread), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, thread, "schedstat"), []byte(schedstat), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestUsageIsSummedOverEveryThread: the first fix probed one thread and under-read half
// load (BUG-1132). The account is every thread's, and a thread whose file is gone or is not
// two numbers adds nothing rather than failing the reading.
// Break: return after the first thread, or read only the process's main thread.
func TestUsageIsSummedOverEveryThread(t *testing.T) {
	dir := t.TempDir()
	writeTask(t, dir, "100", "1000000000 250000000 40\n")
	writeTask(t, dir, "101", "2000000000 500000000 70\n")
	writeTask(t, dir, "102", "500000000 1250000000 9\n")
	writeTask(t, dir, "103", "garbage\n")
	if err := os.MkdirAll(filepath.Join(dir, "104"), 0o700); err != nil {
		t.Fatal(err)
	}
	want := Usage{CPU: 3500 * time.Millisecond, Waited: 2 * time.Second}
	if got := readTasks(dir); got != want {
		t.Fatalf("three threads read as %+v, want their sum %+v", got, want)
	}
	if got := readTasks(filepath.Join(dir, "missing")); got != (Usage{}) {
		t.Fatalf("a missing task list read as %+v, want no record", got)
	}
}

// TestThisProcessHasARecordThatOnlyGrows: on the hosts the harness runs on, the kernel keeps
// the account, and it moves forward while the process works.
func TestThisProcessHasARecordThatOnlyGrows(t *testing.T) {
	before := Read()
	if before.CPU <= 0 {
		t.Skipf("this kernel keeps no scheduler statistics (%s has no readable schedstat): Stretch is 1 here", taskDir)
	}
	var x uint64 = 1
	for start := time.Now(); time.Since(start) < 30*time.Millisecond; {
		x = x*6364136223846793005 + 1442695040888963407
	}
	after := Read()
	if after.CPU <= before.CPU || after.Waited < before.Waited {
		t.Fatalf("after 30 ms of work the record went from %+v to %+v (x=%d), want more CPU and no less waiting", before, after, x)
	}
	t.Logf("30 ms of work on this host: stretch %.3f", Stretch(before, after))
}
