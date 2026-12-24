package harness_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

var errKilledInTheWindow = errors.New("killed between the seat and the row")

// TestSoleMemberAddressChangeUnderFaults runs an address change under faults (fault gate:
// HOARDDB_HARNESS_FAULT, seeds from HOARDDB_HARNESS_SEEDS or HOARDDB_HARNESS_SEED like
// TestRandomSchedule). Each seed walks four rounds on one lone node: a slow disk of a seed-drawn
// length, a clean stop or an abrupt kill, a restart advertising another address (loopback or a
// documentation address), then the checks that the row, the seat and the ledger agree (one entry
// when the address moved, none when it did not) and that the write made before the stop is still
// there. On a seed-drawn round the process also dies inside the update window, after the library's
// seat moved and before the row is proposed (the afterSeat seam ends the open as a crash would); the
// next start must finish it. At the end a second node is registered, which replays the ledger every
// address change left: the check that exposed a replay that refused the entry.
func TestSoleMemberAddressChangeUnderFaults(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_FAULT") == "" {
		t.Skip("a fault-matrix row; set HOARDDB_HARNESS_FAULT=1")
	}
	for _, seed := range seedsToRun(t) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Logf("sole-member address schedule seed=%d", seed)
			rng := rand.New(rand.NewSource(seed))
			c := harness.NewCluster(t, 1, withLogPass(harness.Options{FastDetection: true, ClientAddr: clientBeside, Late: 1}))
			leader := c.Node(c.AwaitLeader(10 * time.Second))
			if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
				t.Fatalf("creating the database: %v", err)
			}
			c.AwaitConverged(10 * time.Second)
			if err := proofCreateBucket(t, c, leader); err != nil {
				t.Fatalf("creating the bucket: %v", err)
			}
			c.AwaitLeases(30 * time.Second)
			listens := c.Addr("n1")
			for round := 0; round < 4; round++ {
				id := fmt.Sprintf("doc-%d", round)
				if _, err := c.Node("n1").Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: id}}); err != nil {
					t.Fatalf("round %d: writing %s: %v", round, id, err)
				}
				c.SlowDisk("n1", time.Duration(rng.Intn(200))*time.Millisecond)
				beforeState := c.Node("n1").State()
				before := len(beforeState.Ledger)
				beforeRow, _ := memberOf(beforeState, "n1")
				kill := rng.Intn(2) == 0
				if kill {
					c.Kill("n1")
				} else {
					c.Stop("n1")
				}
				next := otherLoopback(t, listens)
				if rng.Intn(2) == 0 {
					next = routable(listens)
				}
				if round%2 == 1 {
					next = listens // back to where it listens: the row follows in both directions
				}
				c.SetAdvertise("n1", next)
				c.SlowDisk("n1", 0)
				if rng.Intn(3) == 0 && next != beforeRow.DataAddr {
					cluster.HoldOwnAddressUpdateForTest(nil, func() error { return errKilledInTheWindow })
					err := c.TryRestartFounder("n1")
					cluster.HoldOwnAddressUpdateForTest(nil, nil)
					if !errors.Is(err, errKilledInTheWindow) {
						t.Fatalf("round %d: the open inside the update window ended with %v, want the injected crash", round, err)
					}
				}
				c.RestartFounder("n1")
				state := c.Node("n1").State()
				row, _ := memberOf(state, "n1")
				if row.DataAddr != next || row.ClientAddr != clientBeside("n1", next) {
					t.Fatalf("round %d: row is %s / %s, want %s / %s", round, row.DataAddr, row.ClientAddr, next, clientBeside("n1", next))
				}
				if seat := seatOf(t, c, "n1", "n1"); seat != next {
					t.Fatalf("round %d: seat is %s, want %s", round, seat, next)
				}
				want := before
				if next != beforeRow.DataAddr {
					want++
				}
				if len(state.Ledger) != want {
					t.Fatalf("round %d: the ledger has %d entries, want %d (%s -> %s)", round, len(state.Ledger), want, beforeRow.DataAddr, next)
				}
				// A read a moment after a restart is told to retry while the log tail replays.
				var readErr error
				c.Await("a read of "+id+" after the restart", 30*time.Second, func() bool {
					_, readErr = c.Node("n1").Get(proofCtx(t), proofDB, proofBucket, id)
					return readErr == nil
				})
			}
			// A second node registers: the leader pushes it the ledger and it replays every
			// address change the rounds made.
			joiner := c.OpenJoiner()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := c.Node("n1").JoinRegisterOnly(ctx, joiner, c.Addr(joiner)); err != nil {
				t.Fatalf("registering a second node after the address changes: %v", err)
			}
		})
	}
}
