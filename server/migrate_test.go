package server

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestEmptyMigrateKeyRefused proves that migratedValue reads
// record.Key[0] to tell a blob-metadata key record from an ordinary one, and
// without a length guard an empty or nil Key is an index-out-of-range panic
// rather than a returned error. The migration stream is internode-only and
// cluster-token-authenticated (OpMigrateStart/Data/Done), so an empty key
// reaching here is a damaged frame or an already-trusted-but-compromised
// peer — the target's pull must fail that entry, not crash the process.
func TestEmptyMigrateKeyRefused(t *testing.T) {
	t.Run("nil key is refused as a damaged stream, not a panic", func(t *testing.T) {
		_, err := migratedValue(migrateStreamRecord{Key: nil, Value: []byte("v")}, nil)
		if !errors.Is(err, errMigrateEmptyKey) {
			t.Fatalf("migratedValue(nil key) = %v, want errMigrateEmptyKey", err)
		}
	})

	t.Run("empty key is refused as a damaged stream, not a panic", func(t *testing.T) {
		_, err := migratedValue(migrateStreamRecord{Key: []byte{}, Value: []byte("v")}, nil)
		if !errors.Is(err, errMigrateEmptyKey) {
			t.Fatalf("migratedValue(empty key) = %v, want errMigrateEmptyKey", err)
		}
	})

	t.Run("an ordinary key still passes its value through unchanged", func(t *testing.T) {
		record := migrateStreamRecord{Key: []byte("users/42"), Value: []byte("payload")}
		value, err := migratedValue(record, nil)
		if err != nil {
			t.Fatalf("migratedValue(ordinary key): %v", err)
		}
		if string(value) != "payload" {
			t.Fatalf("migratedValue(ordinary key) = %q, want %q", value, "payload")
		}
	})

	t.Run("a blob-metadata key still routes to the payload-path branch", func(t *testing.T) {
		inlineMeta, err := bson.Marshal(bson.M{})
		if err != nil {
			t.Fatalf("marshal inline blob metadata: %v", err)
		}
		record := migrateStreamRecord{
			Key:   append([]byte{storage.NSBlobMeta}, []byte("blob-1")...),
			Value: inlineMeta,
		}
		value, err := migratedValue(record, nil)
		if err != nil {
			t.Fatalf("migratedValue(blob-meta key, inline content): %v", err)
		}
		if string(value) != string(inlineMeta) {
			t.Fatalf("migratedValue(blob-meta key) changed an inline (path-less) metadata value")
		}
	})
}

// unreadableMigrateAnswerConn answers every send with an OpMigrate frame whose
// payload is not valid BSON, standing in for a peer that answered something
// this build cannot decode.
type unreadableMigrateAnswerConn struct {
	stubPeerConn
}

func (u *unreadableMigrateAnswerConn) SendRequest(context.Context, transport.Lane, transport.Opcode, []byte) (*transport.Frame, error) {
	return &transport.Frame{Opcode: transport.OpMigrate, Payload: []byte{0x01}}, nil
}

// TestAnUnreadableMigrateAnswerSaysSo: a peer answers OpMigrate with a frame the
// asker cannot decode; askNodeToMigrate must name the node and say the answer
// could not be read, not report an empty refusal "node <id>: ". Guard: discard
// the decode error with `_ = bson.Unmarshal` — resp stays at its zero value and
// the call answers an empty refusal (BUG-0420).
func TestAnUnreadableMigrateAnswerSaysSo(t *testing.T) {
	asker := &Cluster{self: ring.Node{ID: "asker"}, peers: make(map[string]*peer)}
	member := ring.Node{ID: "member-1", Addr: "127.0.0.1:1"}
	asker.peerFor(member).installClient(&unreadableMigrateAnswerConn{})

	err := asker.askNodeToMigrate(context.Background(), member, testDatabase, testBucket)
	if err == nil {
		t.Fatal("an unreadable migrate answer reached the asker as a success")
	}
	if !strings.Contains(err.Error(), member.ID) {
		t.Errorf("an unreadable migrate answer reads %q, want it to name member %q", err, member.ID)
	}
	if !strings.Contains(err.Error(), "decoding") {
		t.Errorf("an unreadable migrate answer reads %q, want it to say the answer could not be decoded", err)
	}
}

// The same-named-bucket tests put two same-named buckets in two databases on a
// two-node, RF=2 cluster, so both nodes hold both buckets, and seed one of
// them. These helpers are the only lines that name the seeded-position API,
// so the tests themselves read the same before and after the fix.

// recordSnapshotSeed records on replica c what Cluster.pullBucket records
// when a snapshot of database/bucket pulled from `from` lands at seq.
func recordSnapshotSeed(t *testing.T, c *Cluster, from, database, bucket string, seq uint64) {
	t.Helper()
	if err := c.recordSeeded(from, database, bucket, seq); err != nil {
		t.Fatalf("recording the snapshot position of %s/%s from %s: %v", database, bucket, from, err)
	}
}

// snapshotFloorFor returns the snapshot position replica c holds for an
// entry of database/bucket from `from`.
func snapshotFloorFor(c *Cluster, from, database, bucket string) uint64 {
	return c.seededThroughFor(from, database, bucket)
}

// putPayload is the request body a client put of key into database/bucket
// carries, which is what a replicated entry's payload is.
func putPayload(t *testing.T, database, bucket, key string) []byte {
	t.Helper()
	payload, err := bson.Marshal(InsertRequest{Database: database, Bucket: bucket, Key: key, Data: map[string]interface{}{"n": 1}})
	if err != nil {
		t.Fatalf("marshal put of %s/%s/%s: %v", database, bucket, key, err)
	}
	return payload
}

// holdsKey reports whether a node's own store holds key in database/bucket.
func holdsKey(t *testing.T, s *Server, database, bucket, key string) bool {
	t.Helper()
	resp, err := s.Find(FindRequest{Database: database, Bucket: bucket, Key: key})
	if err != nil {
		t.Fatalf("find %s/%s/%s: %v", database, bucket, key, err)
	}
	return resp.Found
}

// TestLegacySeededPositionsLoadForEverySameNamedBucket is the upgrade
// rule. A replication state file written before the fix keys snapshot
// positions by bare bucket name, without saying which database's snapshot it
// was. Dropping such a position would let the owner's catch-up replay that
// bucket's history over its snapshot, so a legacy position loads
// as a floor for every database's bucket of that name — what the node did
// before the fix — and survives a restart.
func TestLegacySeededPositionsLoadForEverySameNamedBucket(t *testing.T) {
	dataDir := t.TempDir()
	const (
		source = "192.0.2.1:7000"
		bucket = "n"
		floor  = uint64(40)
	)
	legacyFile, err := bson.Marshal(replicationState{
		AppliedFrom:   map[string]uint64{source: 5},
		SeededThrough: map[string]map[string]uint64{source: {bucket: floor}},
	})
	if err != nil {
		t.Fatalf("marshal legacy state: %v", err)
	}
	cluster := newStateTestCluster(t, dataDir)
	if err := os.WriteFile(legacyStatePathOf(cluster), legacyFile, 0o644); err != nil {
		t.Fatalf("write legacy state: %v", err)
	}

	for round, c := range []*Cluster{cluster, restartPositionTestCluster(t, cluster)} {
		if err := importLegacyStateOf(t, c); err != nil {
			t.Fatalf("round %d: import legacy state: %v", round, err)
		}
		if err := c.loadPositions(); err != nil {
			t.Fatalf("round %d: load legacy state: %v", round, err)
		}
		for _, database := range []string{"db1", "db2"} {
			if got := snapshotFloorFor(c, source, database, bucket); got != floor {
				t.Fatalf("round %d: legacy position for %s/%s = %d, want %d", round, database, bucket, got, floor)
			}
		}
		if got := snapshotFloorFor(c, source, "db1", "other"); got != 0 {
			t.Fatalf("round %d: legacy position of %q leaked onto bucket other: %d", round, bucket, got)
		}
		// The second round reads what the first one imported into the store.
	}
}

// TestQualifiedSeededPositionsSurviveARestartBesideLegacyOnes checks the
// persisted form of the qualified positions: a snapshot recorded for db2/n after
// an upgrade is written with its database, reads back as db2/n's alone, and
// leaves the legacy bare-name position it was recorded beside in force for
// every other database's n. A position that did not survive a restart is
// the double apply again: the owner's catch-up would replay db2/n over its snapshot.
func TestQualifiedSeededPositionsSurviveARestartBesideLegacyOnes(t *testing.T) {
	dataDir := t.TempDir()
	const (
		source      = "192.0.2.1:7000"
		bucket      = "n"
		legacyFloor = uint64(40)
		seededAt    = uint64(55)
	)
	legacyFile, err := bson.Marshal(replicationState{
		SeededThrough: map[string]map[string]uint64{source: {bucket: legacyFloor}},
	})
	if err != nil {
		t.Fatalf("marshal legacy state: %v", err)
	}
	upgraded := newStateTestCluster(t, dataDir)
	if err := os.WriteFile(legacyStatePathOf(upgraded), legacyFile, 0o644); err != nil {
		t.Fatalf("write legacy state: %v", err)
	}
	if err := importLegacyStateOf(t, upgraded); err != nil {
		t.Fatalf("import legacy state: %v", err)
	}
	if err := upgraded.loadPositions(); err != nil {
		t.Fatalf("load legacy state: %v", err)
	}
	recordSnapshotSeed(t, upgraded, source, "db2", bucket, seededAt)

	restarted := restartPositionTestCluster(t, upgraded)
	if err := restarted.loadPositions(); err != nil {
		t.Fatalf("load state after the restart: %v", err)
	}
	for _, want := range []struct {
		database string
		floor    uint64
	}{
		{database: "db2", floor: seededAt},
		{database: "db1", floor: legacyFloor},
	} {
		if got := snapshotFloorFor(restarted, source, want.database, bucket); got != want.floor {
			t.Fatalf("after a restart the snapshot position of %s/%s = %d, want %d", want.database, bucket, got, want.floor)
		}
	}
}
