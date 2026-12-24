package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// BenchmarkServeCheckBuild measures what the three serve paths do per answer: build the check
// (clock readings) and ask the lease.
func BenchmarkServeCheckBuild(b *testing.B) {
	boot := bootclock.New()
	lease := NewServedLease(machine.LeaseConfig{Heartbeat: 100e6, StepDown: 2e9, Members: 3, WallClock: true})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lease.Serve(serveCheckNow(boot, wallClock, 5))
	}
}
