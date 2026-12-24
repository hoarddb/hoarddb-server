package harness

import (
	"encoding/binary"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func bug1143Reverse(t *testing.T, bucketID uint64, state, name string) bson.Raw {
	t.Helper()
	id := binary.BigEndian.AppendUint64(nil, bucketID)
	raw, err := bson.Marshal(bson.D{{Key: "_id_", Value: id}, {Key: "state", Value: state}, {Key: "name", Value: name}})
	if err != nil {
		t.Fatalf("encoding a reverse-index document: %v", err)
	}
	return raw
}

// TestTheDropAuditIgnoresAnOrphanOfACreateRetry is BUG-1143. A create whose reverse-index insert
// landed and whose declaration insert did not (its node restarted in between) is retried under a
// new id, and the first id's reverse-index document stays active and names the bucket: the inert
// orphan a create may leave (wire.TestCreateIsIdempotentAcrossACrash). Dropping the bucket frees
// its own id; the audit must not report the orphan, which no declaration ever held, as that
// drop's id left unfreed. The drop's own leftover, a dropping document, is still reported.
func TestTheDropAuditIgnoresAnOrphanOfACreateRetry(t *testing.T) {
	orphan := bug1143Reverse(t, 0x3dfedc3b54f1aa9e, "active", "sched0")
	if problem := leftOfDrop("n1", "sched0", []bson.Raw{orphan}); problem != "" {
		t.Errorf("an active reverse-index document no declaration held was judged a leftover of the drop: %s", problem)
	}
	leaked := bug1143Reverse(t, 0xcc0dfcfe5cdd1a2a, "dropping", "sched0")
	if problem := leftOfDrop("n1", "sched0", []bson.Raw{orphan, leaked}); problem == "" {
		t.Error("the dropped bucket's own reverse-index document, still dropping, was not reported")
	}
}
