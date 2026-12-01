package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestDatabaseDropGateArms pins every arm of databaseDropAtOrBelowMark,
// including the fallback for a marker written before
// created_seq existed, which the cluster tests above no longer reach.
func TestDatabaseDropGateArms(t *testing.T) {
	const database = "gated"
	s := newTestServer(t)
	if resp, err := s.CreateDatabase(database); err != nil || !resp.Success {
		t.Fatalf("creating database %q: %+v, %v", database, resp, err)
	}
	dropPayload, err := bson.Marshal(DeleteDatabaseRequest{Name: database})
	if err != nil {
		t.Fatalf("encoding the drop request: %v", err)
	}
	dropAt := func(seq uint64) storage.WALEntry {
		return storage.WALEntry{Seq: seq, Op: byte(transport.OpDeleteDB), Data: dropPayload}
	}

	cases := []struct {
		name       string
		seq        uint64
		generation databaseGeneration
		wantSkip   bool
		wantErr    bool
	}{
		{name: "not live at replay start: replay rebuilt it, the drop takes it", seq: 5, generation: databaseGeneration{}, wantSkip: false},
		{name: "drop below the live generation's created_seq: stale, skipped", seq: 5, generation: databaseGeneration{live: true, createdSeq: 9}, wantSkip: true},
		{name: "drop at the live generation's created_seq: stale, skipped", seq: 9, generation: databaseGeneration{live: true, createdSeq: 9}, wantSkip: true},
		{name: "drop above the live generation's created_seq: its own uncommitted drop, replayed", seq: 10, generation: databaseGeneration{live: true, createdSeq: 9}, wantSkip: false},
		{name: "legacy marker, pending record, re-created above max_id: skipped", seq: 5, generation: databaseGeneration{live: true, pendingDrop: true, recreated: true}, wantSkip: true},
		{name: "legacy marker, pending record, nothing above max_id: replayed", seq: 5, generation: databaseGeneration{live: true, pendingDrop: true}, wantSkip: false},
		{name: "legacy marker, no record: refused", seq: 5, generation: databaseGeneration{live: true}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			skip, err := s.databaseDropAtOrBelowMark(dropAt(tc.seq), map[string]databaseGeneration{database: tc.generation})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("gate = skip %v, nil error; want a refusal", skip)
				}
				return
			}
			if err != nil {
				t.Fatalf("gate refused: %v", err)
			}
			if skip != tc.wantSkip {
				t.Fatalf("gate skip = %v, want %v", skip, tc.wantSkip)
			}
		})
	}

	t.Run("database not live now: dispatched, which answers not found", func(t *testing.T) {
		missing, err := bson.Marshal(DeleteDatabaseRequest{Name: "never-created"})
		if err != nil {
			t.Fatalf("encoding the drop request: %v", err)
		}
		skip, err := s.databaseDropAtOrBelowMark(storage.WALEntry{Seq: 5, Op: byte(transport.OpDeleteDB), Data: missing}, nil)
		if err != nil || skip {
			t.Fatalf("gate = skip %v, err %v; want neither", skip, err)
		}
	})
}
