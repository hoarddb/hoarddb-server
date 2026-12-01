package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/store"
)

// TTL on a cluster (GAP-14 build doc Step 19, spec §6.2.2–§6.2.3, §6.5).

// TestSweepPausesWhileABucketIsRebuilding (spec §10): a TTL index that is not
// ready — being rebuilt — issues no expiry; its entries are not the truth
// yet. The first pass after it is ready drains the backlog.
func TestSweepPausesWhileABucketIsRebuilding(t *testing.T) {
	s := newTestServer(t)
	now := time.Now()
	seedSessions(t, s, now, 3)
	sessions := servedBucket(t, s, "app", "sessions")
	ready := sessions.declaredIndexes()
	building := cloneSpecs(ready)
	building[0].State = store.IndexBuilding
	sessions.decl.Load().indexSpecs.store(building)
	s.sweepTTL(context.Background(), now)
	if got := countOf(t, s, "sessions"); got != 4 {
		t.Fatalf("a pass over a building TTL index left %d of 4 documents: it expired from half an index", got)
	}
	sessions.decl.Load().indexSpecs.store(ready)
	s.sweepTTL(context.Background(), now)
	if got := countOf(t, s, "sessions"); got != 1 {
		t.Fatalf("the first pass after the index was ready left %d documents, want the live one", got)
	}
}

// TestExpiredDocumentRemovesItsIndexEntries (spec §10): an expiry is an
// ordinary delete, so no entry of any index on the bucket — single,
// compound, unique, null-valued — names the document afterwards.
func TestExpiredDocumentRemovesItsIndexEntries(t *testing.T) {
	s := newTestServer(t)
	now := time.Now()
	createUniqueBucket(t, s, "app", "sessions",
		ttlDeclaration("CreatedAt", 3600),
		"Name",
		map[string]interface{}{"fields": []interface{}{"Name", "Region"}},
		map[string]interface{}{"field": "Token", "unique": true},
	)
	mustInsert(t, s, "app", "sessions", "gone", map[string]interface{}{
		"CreatedAt": primitive.NewDateTimeFromTime(now.Add(-2 * time.Hour)), "Name": "ada", "Token": "t-1",
	})
	s.sweepTTL(context.Background(), now)
	sessions := servedBucket(t, s, "app", "sessions")
	for id := uint16(0); id < 4; id++ {
		for _, entry := range indexEntries(t, s, sessions, id) {
			if strings.HasSuffix(string(entry), "gone") {
				t.Errorf("index %d still names the expired document: %x", id, entry)
			}
		}
	}
	if documentOf(t, s, "app", "sessions", "gone") != nil {
		t.Fatal("precondition: the document did not expire")
	}
}
