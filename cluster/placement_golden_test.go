package cluster

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

const clusterPlacementGolden = "wire/testdata/placement-golden.txt"

type placementGoldenState struct {
	name    string
	rf      int
	members []Member
}

func placementGoldenStates() []placementGoldenState {
	return []placementGoldenState{
		{
			name: "single",
			rf:   1,
			members: []Member{
				{ID: "n1", State: MemberActive},
			},
		},
		{
			name: "three-active",
			rf:   2,
			members: []Member{
				{ID: "n1", State: MemberActive},
				{ID: "n2", State: MemberActive},
				{ID: "n3", State: MemberActive},
			},
		},
		{
			name: "mixed",
			rf:   3,
			members: []Member{
				{ID: "n1", State: MemberActive},
				{ID: "n2", State: MemberDown},
				{ID: "n3", State: MemberLeaving},
				{ID: "n4", State: MemberActive, Witness: true},
				{ID: "n5", State: MemberJoining},
				{ID: "n6", State: MemberDead},
				{ID: "n7", State: MemberRemoved},
			},
		},
	}
}

// ringGoldenLines records ringProjection and, for every slot, its owner and copy set at the
// state's replication factor. The projection is written in the order ringProjection returns it.
func ringGoldenLines(t *testing.T) []string {
	t.Helper()
	var lines []string
	for _, state := range placementGoldenStates() {
		st := ClusterState{Members: state.members}
		lines = append(lines, "state "+state.name)
		for _, entry := range ringProjection(st) {
			lines = append(lines, fmt.Sprintf("projection %s %s %d", state.name, entry.id, entry.rank))
		}
		table := BuildTable(st)
		for slotNumber := 0; slotNumber < tableSlots; slotNumber++ {
			slot := uint16(slotNumber)
			owner := "-"
			if member, ok := table.Owner(slot, state.rf); ok {
				owner = member.ID
			}
			copies := table.Copies(slot, state.rf)
			ids := make([]string, 0, len(copies))
			for _, member := range copies {
				ids = append(ids, member.ID)
			}
			lines = append(lines, fmt.Sprintf("slot %s %d %s %s", state.name, slot, owner, strings.Join(ids, ",")))
		}
	}
	return lines
}

func isRingGoldenLine(line string) bool {
	return strings.HasPrefix(line, "state ") ||
		strings.HasPrefix(line, "projection ") ||
		strings.HasPrefix(line, "slot ")
}

func splitClusterPlacementGolden(text string) (header string, placement, ring []string, ok bool) {
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "level ") {
		return "", nil, nil, false
	}
	header = lines[0]
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		if isRingGoldenLine(line) {
			ring = append(ring, line)
		} else {
			placement = append(placement, line)
		}
	}
	return header, placement, ring, true
}

// TestThePlacementGoldenPinsRingProjectionAndOwners: the placement golden records ringProjection
// and, for each fixed state, every slot's owner and copy set. A change to the projection's ranked
// set or rank ordering, the slot ranking or the owner/copy choice changes the golden. Against: a
// change to either function with the golden left alone.
func TestThePlacementGoldenPinsRingProjectionAndOwners(t *testing.T) {
	generated := ringGoldenLines(t)
	header := fmt.Sprintf("level %d", StateLevel)
	if *updateStateGoldens {
		old, err := os.ReadFile(clusterPlacementGolden)
		if err != nil && !*createStateGoldens {
			t.Fatalf("%s does not exist (%v): -update does not create it unless -create is given", clusterPlacementGolden, err)
		}
		var placement []string
		if err == nil {
			oldHeader, oldPlacement, oldRing, ok := splitClusterPlacementGolden(string(old))
			if !ok {
				t.Fatalf("%s has no level header", clusterPlacementGolden)
			}
			placement = oldPlacement
			if oldHeader == header && len(oldRing) > 0 && !slices.Equal(oldRing, generated) {
				t.Fatalf("%s was recorded at level %d and the build still declares level %d but its ring projection or owners changed: bump cluster.StateLevel and add its row to cluster/stateversions.go first, then regenerate", clusterPlacementGolden, StateLevel, StateLevel)
			}
		}
		lines := append([]string{header}, placement...)
		lines = append(lines, generated...)
		if err := os.WriteFile(clusterPlacementGolden, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(clusterPlacementGolden)
	if err != nil {
		t.Fatalf("%s is missing (%v): regenerate it with 'go test ./cluster -run TestThePlacementGoldenPinsRingProjectionAndOwners -update -create'", clusterPlacementGolden, err)
	}
	gotHeader, gotPlacement, gotRing, ok := splitClusterPlacementGolden(string(raw))
	if !ok {
		t.Fatalf("%s has no level header", clusterPlacementGolden)
	}
	if gotHeader != header {
		t.Fatalf("%s starts %q, want %q", clusterPlacementGolden, gotHeader, header)
	}
	if len(gotPlacement) == 0 {
		t.Fatalf("%s has no key-to-slot placement section", clusterPlacementGolden)
	}
	if !slices.Equal(gotRing, generated) {
		t.Fatalf("the ring projection or the slot owners changed: bump cluster.StateLevel, add its row to cluster/stateversions.go and regenerate %s with 'go test ./cluster -run TestThePlacementGoldenPinsRingProjectionAndOwners -update -create'", clusterPlacementGolden)
	}
}
