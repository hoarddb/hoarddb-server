package main

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// ringRowReply decodes the RING_ADMIN reply of the named ring row.
func ringRowReply(t *testing.T, name string) wire.RingAdminReply {
	t.Helper()
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		if row.Kind != "exchange" || row.Response == nil {
			t.Fatalf("vector %q is not an exchange with a response", name)
		}
		reply, err := wire.DecodeRingAdminReply(ringVectorBytes(t, name, row.Response.PayloadHex))
		if err != nil {
			t.Fatalf("vector %q: the server refuses its own reply: %v", name, err)
		}
		return reply
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_cutover_cases.go) and run 'make vectors'", name)
	return wire.RingAdminReply{}
}

// TestDescribeNodeRowsCarryTheKeyMembers: the driver's describe_node codec is held to a row
// with all three members after refused_peers and cluster_version and a host, and to the v1.1.1 shape, which
// carries password_key alone. The older frozen row stays as it was.
func TestDescribeNodeRowsCarryTheKeyMembers(t *testing.T) {
	member := ringRowReply(t, "ring admin: describe a cluster member").Node
	if member == nil || member.KeyID == "" || member.ClusterIdentity == "" || member.PasswordKey == "" || member.Host == nil {
		t.Fatalf("the cluster member row carries %+v: it needs key_id, cluster_identity, password_key and a host", member)
	}
	// The server forms both ids with cluster.KeyID (a node's own key; the anchor's key for the cluster identity).
	wellFormed := regexp.MustCompile(`^SHA256:[0-9a-f]{64}$`)
	if !wellFormed.MatchString(member.KeyID) || !wellFormed.MatchString(member.ClusterIdentity) || member.KeyID == member.ClusterIdentity {
		t.Fatalf("the cluster member row's key_id %q and cluster_identity %q must be two different SHA256:<64 hex> ids, as the server prints them", member.KeyID, member.ClusterIdentity)
	}
	old := ringRowReply(t, "ring admin: describe a cluster member of v1.1.1").Node
	if old == nil || old.PasswordKey == "" || old.KeyID != "" || old.ClusterIdentity != "" {
		t.Fatalf("the v1.1.1 row carries %+v: it needs password_key alone", old)
	}
	// v1.1.1 is state level 1 (cluster/testdata/state-releases.txt: "1 1.1"), so it answers state_range 1-1
	// and cluster_version 1; a row that claims more would teach a driver a node the release never was.
	if old.Version != "1.1.1" || old.StateRange != "1-1" || old.ClusterVersion != 1 {
		t.Fatalf("the v1.1.1 row says version %q, state_range %q, cluster_version %d: v1.1.1 is state level 1, so 1.1.1, 1-1 and 1", old.Version, old.StateRange, old.ClusterVersion)
	}
	frozen := ringRowReply(t, "ring admin: describe the node that answers").Node
	if frozen == nil || frozen.PasswordKey != "" || frozen.KeyID != "" {
		t.Fatalf("the frozen describe_node row changed: %+v", frozen)
	}
}

// TestDescribeDatabaseStillCopyingRow: a database copying with none of its copies ready is the optional
// pair's edge: copies_total without copies_ready.
func TestDescribeDatabaseStillCopyingRow(t *testing.T) {
	reply := ringRowReply(t, "ring admin: describe a database that is still copying")
	if reply.Cmd != wire.AdminDescribeDatabase || reply.CopiesTotal < 1 || reply.CopiesReady != 0 {
		t.Fatalf("the row carries ready %d of %d: it needs a total and none ready", reply.CopiesReady, reply.CopiesTotal)
	}
	frozen := ringRowReply(t, "ring admin: describe a database")
	if frozen.CopiesTotal != 0 || frozen.CopiesReady != 0 {
		t.Fatalf("the frozen describe_database row changed: %+v", frozen)
	}
}

// TestCreateUserOfAnExistingNameRow: every ring refusal code has a row in which a node answers with it, and
// USER_EXISTS (0x2B) is the one the user store adds. The request is a create_user the server's decoder reads.
func TestCreateUserOfAnExistingNameRow(t *testing.T) {
	const name = "ring admin: create_user of a name that exists"
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		if row.Kind != "exchange" || row.Error == nil || row.Error.Code != int(hc.CodeUserExists) || row.Error.Name != "USER_EXISTS" {
			t.Fatalf("vector %q is %+v: it must be an exchange refused with USER_EXISTS", name, row.Error)
		}
		request, err := wire.DecodeRingAdmin(ringVectorBytes(t, name, row.Request.PayloadHex))
		if err != nil || request.Cmd != wire.AdminCreateUser {
			t.Fatalf("vector %q: the request is %+v, %v: it must be a create_user", name, request, err)
		}
		if len(row.Error.MessageContains) == 0 || !strings.Contains(row.Error.MessageContains[0], "already exists") {
			t.Fatalf("vector %q: message_contains %v must name that the user already exists", name, row.Error.MessageContains)
		}
		return
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_cutover_cases.go) and run 'make vectors'", name)
}

// TestExtraReplyMemberRowIsMarkedForStrictDecoders: the one row that refuses a RING_REPLY with an unknown
// top-level member opens its notes with the tag the Go driver's conformance reads to hold it back, and no
// other row carries the tag.
func TestExtraReplyMemberRowIsMarkedForStrictDecoders(t *testing.T) {
	tagged := 0
	for _, row := range ringGroupVectors(t) {
		marked := strings.HasPrefix(row.Notes, strictDecodersOnly)
		if marked {
			tagged++
		}
		if marked != (row.Name == "ring reply refused: an extra member") {
			t.Errorf("row %q: strict-decoders-only tag is %v; only 'ring reply refused: an extra member' carries it", row.Name, marked)
		}
	}
	if tagged != 1 {
		t.Fatalf("%d rows carry the tag, want 1", tagged)
	}
}

// TestDescribeNodeCatchUpRow: a member that is catching up answers catch_up with all four members,
// and no earlier describe_node row carries it, so the member reaches a driver as a row of its own and
// the answers frozen before it keep their bytes.
func TestDescribeNodeCatchUpRow(t *testing.T) {
	const name = "ring admin: describe a member that is catching up"
	node := ringRowReply(t, name).Node
	if node == nil || node.CatchUp == nil {
		t.Fatalf("vector %q answers %+v: it needs catch_up, the counts a node reports while it is behind", name, node)
	}
	if got := *node.CatchUp; got.PairsBehind < 1 || got.Held < 1 || got.Seeding < 1 || !got.Checked {
		t.Fatalf("vector %q carries catch_up %+v: a member catching up is behind, holding and seeding, and has checked", name, got)
	}
	if got := *node.CatchUp; got.Waiting != 0 || got.WaitingFor != "" || got.WaitingLeftMS != 0 {
		t.Fatalf("vector %q carries waiting fields %+v: the catching-up row waits for no down member", name, got)
	}
	for _, frozen := range []string{"ring admin: describe the node that answers", "ring admin: describe a cluster member",
		"ring admin: describe a cluster member of v1.1.1"} {
		if earlier := ringRowReply(t, frozen).Node; earlier.CatchUp != nil {
			t.Errorf("vector %q now carries catch_up %+v: only %q answers it", frozen, earlier.CatchUp, name)
		}
	}
}

// TestDescribeNodeWaitRow: a describe_node row for a member whose pairs wait for a down member
// carries waiting, waiting_for and waiting_left_ms as top-level members after catch_up (a form
// the pinned driver's decoder skips), and catch_up.held still counts them so an older reader is
// not told the node is caught up.
func TestDescribeNodeWaitRow(t *testing.T) {
	const name = "ring admin: describe a member that waits for a down member"
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		fields := strings.Join(row.Response.Fields, ",")
		for _, field := range []string{"waiting", "waiting_for", "waiting_left_ms"} {
			if !strings.Contains(fields, ","+field+",") && !strings.HasPrefix(fields, field+",") {
				t.Fatalf("vector %q response fields %v lack top-level %s", name, row.Response.Fields, field)
			}
		}
		if strings.Contains(fields, "catch_up.waiting") {
			t.Fatalf("vector %q still writes waiting inside catch_up: %v", name, row.Response.Fields)
		}
		node := ringRowReply(t, name).Node
		if node == nil || node.CatchUp == nil || node.CatchUp.Waiting < 1 || node.CatchUp.WaitingFor == "" || node.CatchUp.WaitingLeftMS < 1 {
			t.Fatalf("vector %q answers %+v: it needs waiting for a named member with time left", name, node)
		}
		if node.CatchUp.Held < node.CatchUp.Waiting {
			t.Fatalf("vector %q catch_up.held = %d below waiting %d: an older reader would call the node caught up", name, node.CatchUp.Held, node.CatchUp.Waiting)
		}
		if _, err := ringwire.DecodeRingAdminReply(ringVectorBytes(t, name, row.Response.PayloadHex)); err != nil {
			t.Fatalf("vector %q: the pinned driver refuses its reply: %v", name, err)
		}
		return
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_cutover_cases.go) and run 'make vectors'", name)
}

// TestDescribeNodeWaitingMembersRow: a node's waiting members have a row in the corpus. A
// describe_node reply whose pairs wait for more than one down member carries the top-level
// waiting_members array after waiting_left_ms and before host, so the wire contract records
// the field the server writes.
func TestDescribeNodeWaitingMembersRow(t *testing.T) {
	const name = "ring admin: describe a member that waits for two down members"
	for _, row := range ringGroupVectors(t) {
		if row.Name != name {
			continue
		}
		fields := strings.Join(row.Response.Fields, ",")
		for _, field := range []string{"waiting_members[].member", "waiting_members[].pairs", "waiting_members[].left_ms"} {
			if !strings.Contains(fields, field) {
				t.Fatalf("vector %q response fields %v lack %s", name, row.Response.Fields, field)
			}
		}
		if !strings.Contains(string(row.Response.PayloadJSON), `"waiting_members"`) {
			t.Fatalf("vector %q payload_json lacks waiting_members: %s", name, row.Response.PayloadJSON)
		}
		node := ringRowReply(t, name).Node
		if node == nil || node.CatchUp == nil {
			t.Fatalf("vector %q answers %+v: it needs catch_up with waiting_members", name, node)
		}
		want := []hc.WaitingMember{{Member: "n2", Pairs: 1, LeftMS: 300000}, {Member: "n1", Pairs: 1, LeftMS: 600000}}
		if !reflect.DeepEqual(node.CatchUp.WaitingMembers, want) {
			t.Fatalf("vector %q waiting_members = %+v, want %+v", name, node.CatchUp.WaitingMembers, want)
		}
		if node.CatchUp.Waiting != 2 || node.CatchUp.WaitingFor != "n2" || node.CatchUp.WaitingLeftMS != 300000 || node.CatchUp.Held < node.CatchUp.Waiting {
			t.Fatalf("vector %q catch_up = %+v: it needs two waiting pairs, n2 first and held at least the waiting count", name, *node.CatchUp)
		}
		if _, err := ringwire.DecodeRingAdminReply(ringVectorBytes(t, name, row.Response.PayloadHex)); err != nil {
			t.Fatalf("vector %q: the pinned driver refuses its reply: %v", name, err)
		}
		return
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_cutover_cases.go) and run 'make vectors'", name)
}
