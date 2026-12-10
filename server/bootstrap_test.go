package server

import (
	"runtime"
	"testing"
)

// pinGOMAXPROCS runs the test at procs operating systems threads and restores
// the previous count when it ends, for the tests of a credential hashed at one
// parallelism and verified at another.
func pinGOMAXPROCS(t *testing.T, procs int) {
	t.Helper()
	previous := runtime.GOMAXPROCS(procs)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
}
