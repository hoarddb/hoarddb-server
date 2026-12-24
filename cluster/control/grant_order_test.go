package control

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBug1200AGrantReadsTheGateBeforeTheEpoch: a grant checks that this leader's FSM covers what the
// cluster committed before it reads the epoch or the lowering history, so every epoch a peer applied
// before the request is at or below the commit index the check covered. A held leader refuses either
// way, so only the order of the reads shows a grant that reads the epoch first. Break: read
// c.cfg.Committed or c.cfg.Lowering before c.cfg.LeaderStateApplied in grant; red.
func TestBug1200AGrantReadsTheGateBeforeTheEpoch(t *testing.T) {
	var reads []string
	control, err := New(Config{
		SelfID: "a", StepDown: time.Second, Clock: bootclock.New(),
		Leader: func() (string, bool) { return "a", true },
		Term:   func() uint64 { return 4 },
		LeaderStateApplied: func() bool {
			reads = append(reads, "gate")
			return true
		},
		Lowering: func() (int64, int64) {
			reads = append(reads, "lowering")
			return 40, 0
		},
		Committed: func() (uint64, uint64) {
			reads = append(reads, "epoch")
			return 7, 40
		},
		VerifyLeader: func(context.Context) (time.Duration, error) { return time.Millisecond, nil },
		Members:      func() []string { return []string{"a", "b", "c"} },
		Addr:         func(string) (string, bool) { return "", false },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = control.Close() })
	if _, _, err := control.grant(context.Background(), "b", transport.Envelope{StateSeq: 40}, transport.LeaseReq{Nonce: 1}); err != nil {
		t.Fatalf("PRECONDITION NOT REACHED: the grant was refused: %v", err)
	}
	gate := slices.Index(reads, "gate")
	for _, later := range []string{"lowering", "epoch"} {
		if at := slices.Index(reads, later); gate < 0 || at < 0 || at < gate {
			t.Fatalf("the grant read %v; want the gate before the %s", reads, later)
		}
	}
}
