package wire

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAHandoffReadyWaitsForTheLogBarrier: the position a HANDOFF_READY carries is a pair's applied
// position, which for a buffered database may rest on log entries not yet fsynced. The READY is sent only
// after the window's barrier made the log durable, and not at all when the barrier fails (the old owner
// then keeps its hold and asks again). Against: a hand-off that vouches for a position before its log
// entries are on disk.
func TestAHandoffReadyWaitsForTheLogBarrier(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fail      bool
		wantReady bool
	}{{"the barrier succeeds", false, true}, {"the barrier fails", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
			slots := u33Moved(t, first, second, 2, "A", "B")
			node := newU33Node("B")
			barriers := 0
			node.h = NewHandoff(HandoffConfig{
				Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry,
				Barrier: func() error {
					barriers++
					if tc.fail {
						return errors.New("fsync: input/output error")
					}
					return nil
				},
			})
			for _, slot := range slots {
				u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 9})
			}
			node.h.OnEpoch(second)
			req := HandoffReq{FromEpoch: 1, ToEpoch: 2, Bitmap: BitmapOfSlots(slots[:1])}
			_ = node.h.OnHandoffReq("A", u33Env(kindHandoffReq, 2, u33DB), req)
			_, _, readies := node.link.counts()
			if barriers == 0 {
				t.Fatal("a READY was considered without the log barrier running")
			}
			if (readies > 0) != tc.wantReady {
				t.Fatalf("%d READY messages were sent with the barrier failing = %v, want sent = %v", readies, tc.fail, tc.wantReady)
			}
		})
	}
}
