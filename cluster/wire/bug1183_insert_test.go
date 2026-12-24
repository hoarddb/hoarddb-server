package wire_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// BUG-1183. Invariant: an insert that names a field is accepted at once, from any node, after the
// alter that added the field was acknowledged. On an unfixed build 20 of 25 inserts are refused as
// undeclared (the owner is another node whose cached declaration is older than its published
// version) or wait the 5 s write concern (the copies refuse the record for the same reason).
func TestBug1183InsertRightAfterAcknowledgedAlter(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	const tries = 25
	failed := 0
	for i := range tries {
		c.AwaitConverged(20 * time.Second)
		field := fmt.Sprintf("Em%04dq", i)
		if err := rig.addField(ctx, rig.leader, field); err != nil {
			t.Fatalf("iteration %d: alter: %v", i, err)
		}
		attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
		began := time.Now()
		_, err := rig.leader.Insert(attempt, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("doc%d", i)}, {Key: field, Value: "v"}})
		cancel()
		if took := time.Since(began); took > 2*time.Second || err != nil {
			failed++
			t.Logf("iteration %d: insert right after the acknowledged alter took %s, err=%v", i, took.Round(time.Millisecond), err)
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d inserts right after an acknowledged alter were refused or waited for the write concern", failed, tries)
	}
}
