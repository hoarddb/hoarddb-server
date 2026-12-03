package main

import (
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// A directory left behind in ring format is refused, and a restart cannot change that, so the exit
// status is the one RestartPreventExitStatus=70 stops on.
func TestBehindFormatRefusalExitsWithTheDivergedCode(t *testing.T) {
	behind := fmt.Errorf("refusing the ring directory: %w", &wire.RingFormatBehindRefusal{Dir: "/d", Format: 14, Release: "the release that wrote it"})
	if got := startFailureExitCode(behind); got != cluster.DivergedExitCode {
		t.Fatalf("behind-format refusal exits %d, want %d", got, cluster.DivergedExitCode)
	}
}
