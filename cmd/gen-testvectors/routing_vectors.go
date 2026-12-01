package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// The routing vectors: clients/testdata/driver-vectors/ring-routing.json, the file beside v1.json that the
// three drivers test their placement and their frame plan against (client-side-routing-v13 build document,
// step V1). v1.json itself does not change: this build changes no wire payload.
//
// Every placement comes from the server's own code and never from a table typed here: the id is encoded by
// store.EncodeComponent, the slot is storage.SlotOf over storage.PlacementKey, and the copy set and owner are
// cluster.BuildTable's SlotTable at the database's replication factor. The plan rows are computed by
// referencePlan, an implementation of rules 1 to 6 of the build document's planFrames written from the
// document's text, because no driver lives in this module; a driver and this file disagreeing about a rule is
// a finding to report, never a row to edit.
//
//	go run ./cmd/gen-testvectors -routing-out ../clients/testdata/driver-vectors
//	go run ./cmd/gen-testvectors -routing-check ../clients/testdata/driver-vectors/ring-routing.json

// routingVectorsFormat is the file's format word. A breaking change to the shape is a new word and a new file,
// never an edit of this one.
const routingVectorsFormat = "hoarddb-ring-routing/1"

// routingVectorsFileName is the one file -routing-out writes.
const routingVectorsFileName = "ring-routing.json"

// routingVectors is the whole file.
type routingVectors struct {
	Format     string             `json:"format"`
	License    string             `json:"license"`
	Members    []routingMember    `json:"members"`
	Databases  []routingDatabase  `json:"databases"`
	Placements []routingPlacement `json:"placements"`
	Plans      []routingPlan      `json:"plans"`
}

// routingMember is one member of the fixed cluster: its id, the state the cluster marks it with, and the
// driver address it publishes (empty when it publishes none, which the fallback of D10 covers).
type routingMember struct {
	ID         string `json:"id"`
	State      string `json:"state"`
	ClientAddr string `json:"client_address"`
}

// routingDatabase is one of the two databases, with its replication factor.
type routingDatabase struct {
	Name string `json:"name"`
	RF   int    `json:"rf"`
}

// routingPlacement is one document's place in the ring: the server's encoded id and slot, and the copy set and
// owner the table gives that slot at the database's replication factor. Copies keep the names the cluster
// marks down, as SlotTable.Copies does; owner is the first of them that is not down, and empty when every one
// is.
type routingPlacement struct {
	Database     string   `json:"database"`
	Bucket       string   `json:"bucket"`
	ID           string   `json:"id"`
	EncodedIDHex string   `json:"encoded_id_hex"`
	Slot         int      `json:"slot"`
	Copies       []string `json:"copies"`
	Owner        string   `json:"owner"`
}

// routingPlan is one scene the plan rules are tested with: a call's keys, the members this client can use for
// it, whether the dialled node is one of them, and the frames rules 1 to 6 produce for it.
type routingPlan struct {
	Name          string             `json:"name"`
	SplitMin      int                `json:"split_min"`
	Keys          []routingPlanKey   `json:"keys"`
	Usable        []string           `json:"usable"`
	DialledUsable bool               `json:"dialled_usable"`
	Frames        []routingPlanFrame `json:"frames"`
	Unreachable   []int              `json:"unreachable"`
}

// routingPlanKey is one key of a call: the placement whose document it is, and whether the caller sent it
// with Local.
type routingPlanKey struct {
	Placement int  `json:"placement"`
	Local     bool `json:"local"`
}

// routingPlanFrame is one frame of the expected plan: a member id, or "" for the dialled node, and the indexes
// of the keys it carries in the call's list.
type routingPlanFrame struct {
	Member string `json:"member"`
	Keys   []int  `json:"keys"`
}

// routingMemberSpec is one member of the fixed cluster before its state is written as a word.
type routingMemberSpec struct {
	ID         string
	State      cluster.MemberState
	ClientAddr string
}

// routingMemberSpecs is the fixed five-member cluster every row is built on: four active members and one down,
// and one active member (node-e) that publishes no driver address. The addresses are documentation addresses
// (.example), never a real one.
var routingMemberSpecs = []routingMemberSpec{
	{ID: "node-a", State: cluster.MemberActive, ClientAddr: "node-a.example:7433"},
	{ID: "node-b", State: cluster.MemberActive, ClientAddr: "node-b.example:7433"},
	{ID: "node-c", State: cluster.MemberActive, ClientAddr: "node-c.example:7433"},
	{ID: "node-d", State: cluster.MemberDown, ClientAddr: "node-d.example:7433"},
	{ID: "node-e", State: cluster.MemberActive},
}

// routingDatabaseSpec says how the placement rows of one database are built: its bucket, its replication
// factor, how many documents it contributes and how their ids are spelled.
type routingDatabaseSpec struct {
	Name       string
	Bucket     string
	RF         int
	Placements int
	IDPrefix   string
}

// routingDatabaseSpecs is the two databases of the file: one at RF 3 and one at RF 1, because the fallback
// rules differ between them. The 64 placements are split so that each database has enough keys to give every
// member of the fixed cluster an owner, a first copy and a down first copy.
var routingDatabaseSpecs = []routingDatabaseSpec{
	{Name: "app", Bucket: "users", RF: 3, Placements: 40, IDPrefix: "u"},
	{Name: "logs", Bucket: "events", RF: 1, Placements: 24, IDPrefix: "e"},
}

// currentRoutingVectors is the file's content at this commit.
func currentRoutingVectors() (routingVectors, error) {
	members, err := routingMemberRows()
	if err != nil {
		return routingVectors{}, err
	}
	placements, err := routingPlacementRows()
	if err != nil {
		return routingVectors{}, err
	}
	plans, err := routingPlans(placements)
	if err != nil {
		return routingVectors{}, err
	}
	databases := make([]routingDatabase, 0, len(routingDatabaseSpecs))
	for _, database := range routingDatabaseSpecs {
		databases = append(databases, routingDatabase{Name: database.Name, RF: database.RF})
	}
	return routingVectors{
		Format:     routingVectorsFormat,
		License:    "Apache-2.0",
		Members:    members,
		Databases:  databases,
		Placements: placements,
		Plans:      plans,
	}, nil
}

// routingMemberRows is the member table with each state written as a word a driver reads.
func routingMemberRows() ([]routingMember, error) {
	members := make([]routingMember, 0, len(routingMemberSpecs))
	for _, spec := range routingMemberSpecs {
		state, err := routingStateWord(spec.State)
		if err != nil {
			return nil, err
		}
		members = append(members, routingMember{ID: spec.ID, State: state, ClientAddr: spec.ClientAddr})
	}
	return members, nil
}

// routingStateWord names a member state as the drivers see it. The fixed cluster holds only the two states
// whose effect on a plan is defined, so any other one is a mistake here, not a row.
func routingStateWord(state cluster.MemberState) (string, error) {
	switch state {
	case cluster.MemberActive:
		return "active", nil
	case cluster.MemberDown:
		return "down", nil
	}
	return "", fmt.Errorf("the fixed cluster holds a member in state %d: the file defines only active and down", state)
}

// routingPlacementRows builds every placement of the file with the server's own key encoding and table.
func routingPlacementRows() ([]routingPlacement, error) {
	table := cluster.BuildTable(cluster.ClusterState{Members: routingClusterMembers()})
	placements := make([]routingPlacement, 0, routingPlacementCount())
	for _, database := range routingDatabaseSpecs {
		for index := 0; index < database.Placements; index++ {
			id := fmt.Sprintf("%s%d", database.IDPrefix, index)
			encoded, err := store.EncodeComponent(id)
			if err != nil {
				return nil, fmt.Errorf("encoding the id %q: %w", id, err)
			}
			slot := storage.SlotOf(storage.PlacementKey(database.Name, database.Bucket, encoded))
			copies := make([]string, 0, database.RF)
			for _, member := range table.Copies(slot, database.RF) {
				copies = append(copies, member.ID)
			}
			owner := ""
			if member, ok := table.Owner(slot, database.RF); ok {
				owner = member.ID
			}
			placements = append(placements, routingPlacement{
				Database:     database.Name,
				Bucket:       database.Bucket,
				ID:           id,
				EncodedIDHex: hex.EncodeToString(encoded),
				Slot:         int(slot),
				Copies:       copies,
				Owner:        owner,
			})
		}
	}
	return placements, nil
}

// routingPlacementCount is how many placement rows the two databases contribute.
func routingPlacementCount() int {
	count := 0
	for _, database := range routingDatabaseSpecs {
		count += database.Placements
	}
	return count
}

// routingClusterMembers is the fixed cluster as the cluster package's own member rows.
func routingClusterMembers() []cluster.Member {
	members := make([]cluster.Member, 0, len(routingMemberSpecs))
	for _, spec := range routingMemberSpecs {
		members = append(members, cluster.Member{ID: spec.ID, State: spec.State, ClientAddr: spec.ClientAddr})
	}
	return members
}

// routingDownMembers is the set of member ids the cluster marks down, which a plan key's copy set never holds.
func routingDownMembers() map[string]bool {
	down := map[string]bool{}
	for _, spec := range routingMemberSpecs {
		if spec.State == cluster.MemberDown {
			down[spec.ID] = true
		}
	}
	return down
}

// routingMemberIDs is every member id of the view, the list rule 6 chooses from.
func routingMemberIDs() []string {
	ids := make([]string, 0, len(routingMemberSpecs))
	for _, spec := range routingMemberSpecs {
		ids = append(ids, spec.ID)
	}
	return ids
}

// routingUsableMembers is the set of members this client can use in most rows: every member the cluster does
// not mark down that publishes a driver address. node-d is down, so no plan ranks it, and node-e publishes no
// address, so this client cannot reach it (D10, D11).
func routingUsableMembers() []string {
	usable := make([]string, 0, len(routingMemberSpecs))
	for _, spec := range routingMemberSpecs {
		if spec.State != cluster.MemberDown && spec.ClientAddr != "" {
			usable = append(usable, spec.ID)
		}
	}
	return usable
}

// routingPlanRow is one plan row before its expected frames are worked out.
type routingPlanRow struct {
	Name          string
	SplitMin      int
	Keys          []routingPlanKey
	Usable        []string
	DialledUsable bool
}

// routingPlans builds the scenes and computes each one's frames with referencePlan.
func routingPlans(placements []routingPlacement) ([]routingPlan, error) {
	rows, err := routingPlanRows(placements)
	if err != nil {
		return nil, err
	}
	down := routingDownMembers()
	memberIDs := routingMemberIDs()
	plans := make([]routingPlan, 0, len(rows))
	for _, row := range rows {
		keys := make([]referencePlanKey, 0, len(row.Keys))
		for _, key := range row.Keys {
			placement := placements[key.Placement]
			copies := make([]string, 0, len(placement.Copies))
			for _, member := range placement.Copies {
				if !down[member] {
					copies = append(copies, member)
				}
			}
			keys = append(keys, referencePlanKey{copies: copies, local: key.Local})
		}
		usable := func(member string) bool {
			if member == "" {
				return row.DialledUsable
			}
			return slices.Contains(row.Usable, member)
		}
		result := referencePlan(keys, row.SplitMin, usable, memberIDs)
		plan := routingPlan{
			Name:          row.Name,
			SplitMin:      row.SplitMin,
			Keys:          row.Keys,
			Usable:        append([]string{}, row.Usable...),
			DialledUsable: row.DialledUsable,
			Frames:        make([]routingPlanFrame, 0, len(result.frames)),
			Unreachable:   append([]int{}, result.unreachable...),
		}
		for _, frame := range result.frames {
			plan.Frames = append(plan.Frames, routingPlanFrame{Member: frame.member, Keys: frame.keys})
		}
		plans = append(plans, plan)
	}
	return plans, nil
}

// routingPlanRows is the scenes the file covers: rules 1 to 6 of the build document's planFrames, and the four
// plans of a lone keyed call (one key at split_min 1) of phase K.
func routingPlanRows(placements []routingPlacement) ([]routingPlanRow, error) {
	const app = "app"
	const logs = "logs"
	usable := routingUsableMembers()
	anyPlacement := func(routingPlacement) bool { return true }

	rows := make([]routingPlanRow, 0, 14)
	add := func(name string, splitMin int, rowUsable []string, dialledUsable bool, keys []routingPlanKey) error {
		if len(keys) == 0 {
			return fmt.Errorf("plan row %q: the fixed cluster gives it no placement to hold", name)
		}
		rows = append(rows, routingPlanRow{Name: name, SplitMin: splitMin, Keys: keys, Usable: rowUsable, DialledUsable: dialledUsable})
		return nil
	}

	// Rule 1: a call under the threshold is one frame to the dialled node.
	if err := add("a batch under the split threshold", 16, usable, true,
		routingKeys(routingSelect(placements, app, 15, anyPlacement), false)); err != nil {
		return nil, err
	}
	// Rule 2: a call over it is split by owner.
	if err := add("a batch split by owner", 16, usable, true,
		routingKeys(routingSelect(placements, app, 20, ownerAmong(usable)), false)); err != nil {
		return nil, err
	}
	// Rule 2 with the best-ranked copy down: that name is gone from the copy set before the plan runs.
	if err := add("the first copy is down", 1, usable, true,
		routingKeys(routingSelect(placements, app, -1, firstCopyIs("node-d")), false)); err != nil {
		return nil, err
	}
	// Rule 2 with the owner one this client cannot use, at RF 3: the next name of the copy set carries the key.
	if err := add("the owner is not usable at RF 3", 1, []string{"node-a", "node-b"}, true,
		routingKeys(routingSelect(placements, app, -1, ownerIs("node-c")), false)); err != nil {
		return nil, err
	}
	// The same at RF 1, where there is no second name and the key goes to the dialled node (D10).
	if err := add("the owner is not usable at RF 1", 1, []string{"node-a", "node-b"}, true,
		routingKeys(routingSelect(placements, logs, -1, ownerIs("node-c")), false)); err != nil {
		return nil, err
	}
	// Rule 2 with the owner publishing no driver address: no client can reach it, so its keys move on.
	if err := add("the owner publishes no driver address", 1, usable, true,
		routingKeys(routingSelect(placements, app, -1, ownerIs("node-e")), false)); err != nil {
		return nil, err
	}
	// Rule 3: local keys, covered by as few members as possible.
	if err := add("every key is local", 1, usable, true,
		routingKeys(routingSelect(placements, app, 12, ownerAmong(usable)), true)); err != nil {
		return nil, err
	}
	// Rule 3 beside rule 2: local and plain keys of one call share the members they agree on.
	plain := routingKeys(routingSelect(placements, app, 6, ownerIs("node-b")), false)
	local := routingKeys(routingSelect(placements, app, 6, copiesInclude("node-b")), true)
	if len(plain) == 0 || len(local) == 0 {
		return nil, fmt.Errorf("plan row %q: the fixed cluster gives it no placement to hold", "local and plain keys in one call")
	}
	rows = append(rows, routingPlanRow{Name: "local and plain keys in one call", SplitMin: 1, Keys: append(plain, local...), Usable: usable, DialledUsable: true})
	// Rule 6: the dialled node itself cannot be used, so its keys go to the smallest usable member.
	if err := add("the dialled node cannot be used", 1, usable, false,
		routingKeys(routingSelect(placements, logs, -1, firstCopyIs("node-d")), false)); err != nil {
		return nil, err
	}
	// Rule 6 with nothing usable at all: the call has no frame to send.
	if err := add("no member can be used", 1, nil, false,
		routingKeys(routingSelect(placements, app, 5, anyPlacement), false)); err != nil {
		return nil, err
	}
	// Phase K: the plan of a lone keyed call is one key at split_min 1, in the four shapes it can take.
	if err := add("one key, its owner is usable", 1, usable, true,
		routingKeys(routingSelect(placements, app, 1, ownerIs("node-a")), false)); err != nil {
		return nil, err
	}
	if err := add("one key, its owner cannot be used at RF 3", 1, []string{"node-a", "node-b"}, true,
		routingKeys(routingSelect(placements, app, 1, ownerIs("node-c")), false)); err != nil {
		return nil, err
	}
	if err := add("one key, its owner cannot be used at RF 1", 1, []string{"node-a", "node-b"}, true,
		routingKeys(routingSelect(placements, logs, 1, ownerIs("node-c")), false)); err != nil {
		return nil, err
	}
	if err := add("one key, nothing can be used", 1, nil, false,
		routingKeys(routingSelect(placements, app, 1, anyPlacement), false)); err != nil {
		return nil, err
	}
	return rows, nil
}

// routingSelect returns, in file order, the indexes of up to limit placements of one database that keep
// accepts; limit below zero means every one of them.
func routingSelect(placements []routingPlacement, database string, limit int, keep func(routingPlacement) bool) []int {
	var indexes []int
	for index, placement := range placements {
		if placement.Database != database || !keep(placement) {
			continue
		}
		indexes = append(indexes, index)
		if limit >= 0 && len(indexes) == limit {
			break
		}
	}
	return indexes
}

// routingKeys turns placement indexes into the keys of a call.
func routingKeys(indexes []int, local bool) []routingPlanKey {
	keys := make([]routingPlanKey, 0, len(indexes))
	for _, index := range indexes {
		keys = append(keys, routingPlanKey{Placement: index, Local: local})
	}
	return keys
}

// ownerAmong keeps the placements whose owner is one of members.
func ownerAmong(members []string) func(routingPlacement) bool {
	return func(placement routingPlacement) bool { return slices.Contains(members, placement.Owner) }
}

// ownerIs keeps the placements whose owner is member.
func ownerIs(member string) func(routingPlacement) bool {
	return func(placement routingPlacement) bool { return placement.Owner == member }
}

// firstCopyIs keeps the placements whose best-ranked copy is member.
func firstCopyIs(member string) func(routingPlacement) bool {
	return func(placement routingPlacement) bool {
		return len(placement.Copies) > 0 && placement.Copies[0] == member
	}
}

// copiesInclude keeps the placements whose copy set holds member.
func copiesInclude(member string) func(routingPlacement) bool {
	return func(placement routingPlacement) bool { return slices.Contains(placement.Copies, member) }
}

// runRoutingVectors is the -routing-out and -routing-check mode: write the file, or compare a committed one.
// Neither needs a server, and neither touches v1.json.
func runRoutingVectors(outDir, checkPath string, stdout io.Writer) error {
	if outDir != "" {
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return fmt.Errorf("creating %s: %w", outDir, err)
		}
		target, err := writeRoutingVectors(outDir)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "wrote %s\n", target)
		return err
	}
	if err := checkRoutingVectors(checkPath); err != nil {
		return err
	}
	_, err := fmt.Fprintf(stdout, "%s matches the server's table and the plan rules\n", checkPath)
	return err
}

// encodeRoutingVectors is the file's bytes: indented and newline-terminated, so two generations compare byte
// for byte.
func encodeRoutingVectors() ([]byte, error) {
	vectors, err := currentRoutingVectors()
	if err != nil {
		return nil, err
	}
	encoded, err := json.MarshalIndent(vectors, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encoding the routing vectors: %w", err)
	}
	return append(encoded, '\n'), nil
}

// writeRoutingVectors writes the routing file into dir.
func writeRoutingVectors(dir string) (string, error) {
	encoded, err := encodeRoutingVectors()
	if err != nil {
		return "", err
	}
	target := filepath.Join(dir, routingVectorsFileName)
	if err := os.WriteFile(target, encoded, 0o644); err != nil {
		return "", fmt.Errorf("writing %s: %w", target, err)
	}
	return target, nil
}

// checkRoutingVectors compares the routing file at path with the current content. It returns nil when they are
// byte for byte the same.
func checkRoutingVectors(path string) error {
	committed, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading the committed routing vectors: %w (regenerate with 'make routing-vectors')", err)
	}
	current, err := encodeRoutingVectors()
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, current) {
		return fmt.Errorf("%s does not match the server at this commit; regenerate with 'make routing-vectors' and review the diff: a rule that changed is a change to all three drivers", path)
	}
	return nil
}

// referencePlanKey is one key a plan is computed from: its copy set with the members the cluster marks down
// removed, best first, and whether the caller sent it with Local.
type referencePlanKey struct {
	copies []string
	local  bool
}

// referencePlanFrame is one frame: a member id, or "" for the dialled node, and the indexes of the keys it
// carries in the call's list.
type referencePlanFrame struct {
	member string
	keys   []int
}

// referencePlanResult is what referencePlan returns: the frames in rule 5's order, and the keys no frame could
// carry.
type referencePlanResult struct {
	frames      []referencePlanFrame
	unreachable []int
}

// referencePlan is planFrames of the build document, written from its rules 1 to 6 rather than from a driver:
// the drivers are other modules, so this function is where every expected frame in the file comes from. usable
// reports whether this client can use a member for this call, and is asked about "" for the dialled node.
func referencePlan(keys []referencePlanKey, splitMin int, usable func(member string) bool, members []string) referencePlanResult {
	ordered := slices.Clone(members)
	slices.Sort(ordered)
	groups := map[string][]int{}
	placed := make([]bool, len(keys))

	if len(keys) < splitMin {
		// Rule 1: under the threshold the whole call is one frame to the dialled node, un-routed.
		for index := range keys {
			groups[""] = append(groups[""], index)
			placed[index] = true
		}
	} else {
		// Rule 2: a key that is not local goes to the first name of its copy set this client can use. A key
		// with no such name, or with no copy at all, goes to the dialled node.
		for index, key := range keys {
			if key.local {
				continue
			}
			member := referenceFirstUsable(key.copies, usable)
			groups[member] = append(groups[member], index)
			placed[index] = true
		}
		// Rule 3: local keys are covered by as few members as possible. While one is unplaced, take the usable
		// member that is a copy of the most of them (the smallest id on a tie) and place those keys with it.
		for {
			member, covered := referenceBestCopy(keys, placed, ordered, usable)
			if member == "" {
				break
			}
			groups[member] = append(groups[member], covered...)
			for _, index := range covered {
				placed[index] = true
			}
		}
		// A local key with no usable copy goes to the dialled node.
		for index := range keys {
			if !placed[index] {
				groups[""] = append(groups[""], index)
				placed[index] = true
			}
		}
	}

	var result referencePlanResult
	// Rule 6: the dialled node carries the "" group only while this client can use it. Otherwise the group
	// moves to the usable member with the smallest id, and with no member usable its keys are unreachable.
	if dialled := groups[""]; len(dialled) > 0 {
		delete(groups, "")
		switch smallest := referenceSmallestUsable(ordered, usable); {
		case usable(""):
			groups[""] = dialled
		case smallest != "":
			groups[smallest] = append(groups[smallest], dialled...)
		default:
			result.unreachable = append(result.unreachable, dialled...)
		}
	}
	// Rules 4 and 5: one group is one frame, frames ordered by member id ascending with the dialled node last,
	// keys ascending inside a frame.
	for _, member := range referenceFrameOrder(groups) {
		frame := referencePlanFrame{member: member, keys: slices.Clone(groups[member])}
		slices.Sort(frame.keys)
		result.frames = append(result.frames, frame)
	}
	slices.Sort(result.unreachable)
	return result
}

// referenceFirstUsable is rule 2's choice: the first name of a copy set this client can use, or "".
func referenceFirstUsable(copies []string, usable func(member string) bool) string {
	for _, member := range copies {
		if usable(member) {
			return member
		}
	}
	return ""
}

// referenceBestCopy is rule 3's choice: the usable member that is a copy of the most unplaced local keys, the
// smallest id breaking a tie, and those keys.
func referenceBestCopy(keys []referencePlanKey, placed []bool, ordered []string, usable func(member string) bool) (string, []int) {
	best, bestCovered := "", []int(nil)
	for _, member := range ordered {
		if !usable(member) {
			continue
		}
		var covered []int
		for index, key := range keys {
			if placed[index] || !key.local || !slices.Contains(key.copies, member) {
				continue
			}
			covered = append(covered, index)
		}
		if len(covered) == 0 {
			continue
		}
		if len(covered) > len(bestCovered) || (len(covered) == len(bestCovered) && member < best) {
			best, bestCovered = member, covered
		}
	}
	return best, bestCovered
}

// referenceSmallestUsable is rule 6's choice: the smallest member id this client can use, or "".
func referenceSmallestUsable(ordered []string, usable func(member string) bool) string {
	for _, member := range ordered {
		if usable(member) {
			return member
		}
	}
	return ""
}

// referenceFrameOrder is rule 5's order: member ids ascending, the dialled node ("") last.
func referenceFrameOrder(groups map[string][]int) []string {
	order := make([]string, 0, len(groups))
	for member := range groups {
		if member != "" {
			order = append(order, member)
		}
	}
	slices.Sort(order)
	if _, dialled := groups[""]; dialled {
		order = append(order, "")
	}
	return order
}
