package wire

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestNodeSeedSourcesAnswerTheHorizonEntryOnlyForASeedingHolder: a pair with no owner and no copy to ask
// is seeded from the member its catch-up chose below the horizon, and only while the pair holds a seeding
// record and that member is still a committed holder. Any other answer is empty and ends the entry
// (BUG-1195). The seedSourceList table covers the list; this covers the node glue that feeds it.
// [BREAK: never consult the map] [BREAK: force the seeding-record check] [BREAK: trust the entry without Handoff.Holders]
// [BREAK: drop the lazy forgetHorizon]
func TestNodeSeedSourcesAnswerTheHorizonEntryOnlyForASeedingHolder(t *testing.T) {
	const slot, db = uint16(7), uint64(3)
	key := reconcileKey{slot, db}

	for _, tc := range []struct {
		name       string
		holder     bool
		seeding    bool
		want       []string
		entryAfter string
	}{
		{"a seeding pair and a committed holder: the member that answered", true, true, []string{"stand-in"}, "stand-in"},
		{"a committed holder but no seeding record: nothing, and the entry ends", true, false, nil, ""},
		{"a seeding pair but the member holds no committed copy: nothing, and the entry ends", false, true, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := s0OpenClusterNode(t, t.TempDir(), nil)
			parts := node.cl.seeding.Load()
			node.noteHorizon(slot, db, "stand-in")
			if tc.holder {
				node.handoff.mu.Lock()
				node.handoff.states = map[string]cluster.MemberState{"stand-in": cluster.MemberActive}
				bits := make([]byte, machine.BitmapBytes)
				if err := machine.Set(bits, slot); err != nil {
					t.Fatalf("setting slot %d in the holder's bitmap: %v", slot, err)
				}
				node.handoff.seeded = []cluster.SeedBitmap{{Node: "stand-in", DBID: int64(db), Bits: bits}}
				node.handoff.mu.Unlock()
			}
			if tc.seeding {
				record := SeedRecord{}
				record.State = machine.SeedSeeding
				parts.recon.mu.Lock()
				parts.recon.pairs[key] = &reconcilePair{disk: record, present: true}
				parts.recon.mu.Unlock()
			}
			if got := node.seedSources(slot, db); !slices.Equal(got, tc.want) {
				t.Fatalf("seedSources = %v, want %v", got, tc.want)
			}
			if got := parts.horizonSource(slot, db); got != tc.entryAfter {
				t.Fatalf("the horizon entry after the call is %q, want %q", got, tc.entryAfter)
			}
		})
	}
}
