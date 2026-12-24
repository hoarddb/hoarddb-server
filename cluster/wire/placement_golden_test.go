package wire

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

const placementGolden = "testdata/placement-golden.txt"

type placementCase struct {
	db, bucket, id string
}

// placementOfGoldenLines records PlacementOf for fixed keys: the database and bucket prefixes
// that test distinct length boundaries, a declaration key and an ordinary document key.
func placementOfGoldenLines(t *testing.T) []string {
	t.Helper()
	cases := []placementCase{
		{"app", "users", "alice"},
		{"app", "users", "bob"},
		{"app", "orders", "order-123"},
		{"ab", "c", "ab-c"},
		{"a", "bc", "a-bc"},
		{"_buckets", "users", "users"},
		{"db.with.dot", "bucket-name", "id_with_underscore"},
	}
	lines := make([]string, 0, len(cases))
	for _, c := range cases {
		slot, err := PlacementOf(c.db, c.bucket, c.id)
		if err != nil {
			t.Fatalf("PlacementOf(%q, %q, %q): %v", c.db, c.bucket, c.id, err)
		}
		lines = append(lines, fmt.Sprintf("placement %s %s %s %d", c.db, c.bucket, c.id, slot))
	}
	return lines
}

func splitPlacementGolden(text string) (header string, placement, rings []string, ok bool) {
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "level ") {
		return "", nil, nil, false
	}
	header = lines[0]
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "placement ") {
			placement = append(placement, line)
		} else {
			rings = append(rings, line)
		}
	}
	return header, placement, rings, true
}

// TestThePlacementGoldenPinsPlacementOf: the placement golden records PlacementOf (key to slot)
// beside the cluster-side ring projection and slot owners. A change to the placement key
// encoding, the slot hash or the document placement function changes the golden. Against: a
// change to PlacementOf with the golden left alone.
func TestThePlacementGoldenPinsPlacementOf(t *testing.T) {
	generated := placementOfGoldenLines(t)
	header := fmt.Sprintf("level %d", cluster.StateLevel)
	if *updateOnDiskGolden {
		old, err := os.ReadFile(placementGolden)
		if err != nil && !*createOnDiskGolden {
			t.Fatalf("%s does not exist (%v): -update does not create it unless -create is given", placementGolden, err)
		}
		var rings []string
		if err == nil {
			oldHeader, oldPlacement, oldRings, ok := splitPlacementGolden(string(old))
			if !ok {
				t.Fatalf("%s has no level header", placementGolden)
			}
			rings = oldRings
			if oldHeader == header && len(oldPlacement) > 0 && !slices.Equal(oldPlacement, generated) {
				t.Fatalf("%s was recorded at level %d, the build still declares it, and the contents changed: bump cluster.StateLevel and add its row to cluster/stateversions.go first, then regenerate", placementGolden, cluster.StateLevel)
			}
		}
		lines := append([]string{header}, generated...)
		lines = append(lines, rings...)
		if err := os.WriteFile(placementGolden, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(placementGolden)
	if err != nil {
		t.Fatalf("%s is missing (%v): regenerate it with 'go test ./cluster/wire -run TestThePlacementGoldenPinsPlacementOf -update -create'", placementGolden, err)
	}
	gotHeader, gotPlacement, gotRings, ok := splitPlacementGolden(string(raw))
	if !ok {
		t.Fatalf("%s has no level header", placementGolden)
	}
	if gotHeader != header {
		t.Fatalf("%s starts %q, want %q", placementGolden, gotHeader, header)
	}
	if len(gotRings) == 0 {
		t.Fatalf("%s has no ring projection and slot owners section", placementGolden)
	}
	if !slices.Equal(gotPlacement, generated) {
		t.Fatalf("the placement of the fixed keys changed: bump cluster.StateLevel, add its row to cluster/stateversions.go and regenerate %s with 'go test ./cluster/wire -run TestThePlacementGoldenPinsPlacementOf -update -create'", placementGolden)
	}
}
