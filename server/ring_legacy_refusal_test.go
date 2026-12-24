package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// legacyDataProbes is one request per kind of legacy data opcode a ring node must refuse: the
// driver's root package speaks these, and answering them from a second, empty catalog read as
// data loss (BUG-0950).
func legacyDataProbes() map[string]struct {
	op      transport.Opcode
	request any
	write   bool
} {
	type probe = struct {
		op      transport.Opcode
		request any
		write   bool
	}
	return map[string]probe{
		"get":             {transport.OpGet, &DeleteRequest{Database: "app", Bucket: "User", Key: "ada"}, false},
		"put":             {transport.OpPut, &InsertRequest{Database: "app", Bucket: "User", Key: "ada", Data: map[string]interface{}{"Name": "Ada"}}, true},
		"upsert":          {transport.OpUpsert, &InsertRequest{Database: "app", Bucket: "User", Key: "ada", Data: map[string]interface{}{"Name": "Ada"}}, true},
		"delete":          {transport.OpDelete, &DeleteRequest{Database: "app", Bucket: "User", Key: "ada"}, true},
		"exists":          {transport.OpExists, &DeleteRequest{Database: "app", Bucket: "User", Key: "ada"}, false},
		"fifo push":       {transport.OpFIFOPush, &PushRequest{Database: "app", Bucket: "Log", Data: map[string]interface{}{"n": 1}}, true},
		"create database": {transport.OpCreateDB, &CreateDatabaseRequest{Name: "legacy_stray"}, false},
		"create bucket":   {transport.OpCreateBucket, &CreateBucketRequest{Database: "app", Name: "legacy_stray", Type: BucketTypeHash}, false},
		"list databases":  {transport.OpListDBs, &ListDatabasesRequest{}, false},
		"list buckets":    {transport.OpListBuckets, &ListBucketsRequest{Database: "app"}, false},
		"count":           {transport.OpCount, &CountRequest{Database: "app", Bucket: "User"}, false},
		"scan":            {transport.OpScan, &ScanRequest{Database: "app", Bucket: "User"}, false},
		"bucket stats":    {transport.OpBucketStats, &BucketStatsRequest{Database: "app", Bucket: "User"}, false},
		"delete database": {transport.OpDeleteDB, &DeleteDatabaseRequest{Name: "app"}, false},
	}
}

// TestRingNodeRefusesLegacyDataOpcodes: a legacy client that logs in and then speaks a data
// opcode gets one refusal that names the layout, the client to use and what was not done, and
// never an answer from a legacy catalog (BUG-0950).
func TestRingNodeRefusesLegacyDataOpcodes(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	client := dialTCPServer(t, addr)
	client.login()
	for name, probe := range legacyDataProbes() {
		t.Run(name, func(t *testing.T) {
			frame := client.callRaw(probe.op, probe.request)
			if frame.Opcode != transport.OpError {
				t.Fatalf("%s was answered %s, want OpError", probe.op, frame.Opcode)
			}
			var refusal ErrorResponse
			if err := bson.Unmarshal(frame.Payload, &refusal); err != nil {
				t.Fatalf("decode the refusal: %v", err)
			}
			for _, want := range []string{"ring mode", "hoarddb-go/ring", "hoarddb"} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("refusal %q does not contain %q", refusal.Message, want)
				}
			}
			if refusal.Code != int(transport.ErrInvalidArgument) {
				t.Errorf("code %d, want INVALID_ARGUMENT (%d): a retry cannot succeed", refusal.Code, transport.ErrInvalidArgument)
			}
			if probe.write && refusal.WriteOutcome != outcomeNotApplied {
				t.Errorf("write outcome %q, want %q", refusal.WriteOutcome, outcomeNotApplied)
			}
		})
	}
}

// TestRingNodeLegacyRefusalCreatesNoLegacyCatalogEntry: the create a legacy client sent leaves
// nothing in the legacy catalog, so no second catalog grows beside the ring's (BUG-0950).
func TestRingNodeLegacyRefusalCreatesNoLegacyCatalogEntry(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	client := dialTCPServer(t, addr)
	client.login()
	client.callRaw(transport.OpCreateDB, &CreateDatabaseRequest{Name: "legacy_stray"})
	client.callRaw(transport.OpCreateBucket, &CreateBucketRequest{Database: "legacy_stray", Name: "User", Type: BucketTypeHash})
	listed, err := qs.core.ListDatabases(ListDatabasesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, database := range listed.Databases {
		if database.Name == "legacy_stray" {
			t.Fatalf("the legacy catalog holds %q after a refused create", database.Name)
		}
	}
}

// TestRingNodeStillServesRingAndHandshakeAfterLegacyRefusal: the refusal is per frame; the
// session stays open, the ring opcodes answer, and a database made over the ring is the one
// a legacy list cannot see.
func TestRingNodeStillServesRingAndHandshakeAfterLegacyRefusal(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	client := dialTCPServer(t, addr)
	client.login()
	if frame := client.callRaw(transport.OpGet, &DeleteRequest{Database: "app", Bucket: "User", Key: "ada"}); frame.Opcode != transport.OpError {
		t.Fatalf("legacy get answered %s", frame.Opcode)
	}
	ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "app"})
	shown := ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminShowDatabases})
	if len(shown.Databases) != 1 || shown.Databases[0].Name != "app" {
		t.Fatalf("show databases over the ring = %+v, want app", shown.Databases)
	}
	if frame := client.callRaw(transport.OpPing, struct{}{}); frame.Opcode == transport.OpError {
		t.Fatalf("PING after a refusal was answered %s", frame.Opcode)
	}
	if frame := client.callRaw(transport.OpHealthCheck, &HealthRequest{}); frame.Opcode == transport.OpError {
		t.Fatalf("health check was refused as a legacy opcode: %q", frame.Payload)
	}
	if frame := client.callRaw(transport.OpUserList, &UserListRequest{}); frame.Opcode == transport.OpError {
		t.Fatalf("user list was refused as a legacy opcode: %q", frame.Payload)
	}
}

// TestEveryOpcodeIsClassifiedForLegacyRefusal is the mechanical guard for the legacy data-opcode
// refusal list: every transport.Op* constant must be a ring opcode, refused as legacy data, or
// explicitly listed as non-data. A new opcode left out of all three would pass silently through
// refuseLegacyData to the legacy handler on a ring node (BUG-1223).
func TestEveryOpcodeIsClassifiedForLegacyRefusal(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../transport/opcodes.go", nil, 0)
	if err != nil {
		t.Fatalf("parse transport/opcodes.go: %v", err)
	}

	found := make(map[string]uint8)
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok {
			return true
		}
		ident, ok := spec.Type.(*ast.Ident)
		if !ok || ident.Name != "Opcode" {
			return true
		}
		for i, name := range spec.Names {
			if i >= len(spec.Values) {
				continue
			}
			lit, ok := spec.Values[i].(*ast.BasicLit)
			if !ok || lit.Kind != token.INT {
				continue
			}
			value, err := strconv.ParseUint(lit.Value, 0, 8)
			if err != nil {
				t.Fatalf("parse opcode value for %s: %v", name.Name, err)
			}
			found[name.Name] = uint8(value)
		}
		return true
	})
	if len(found) < 40 {
		t.Fatalf("parsed only %d opcode constants; the parser or the file layout changed", len(found))
	}

	ringOpcodes := map[transport.Opcode]bool{
		transport.OpRingList: true, transport.OpRingCount: true, transport.OpRingKeyed: true,
		transport.OpRingAdmin: true, transport.OpRingTopology: true, transport.OpRingReply: true,
		transport.OpRingBatch: true, transport.OpRingGetMany: true,
	}
	for name, value := range found {
		op := transport.Opcode(value)
		if ringOpcodes[op] || legacyDataOpcodes[op] || nonDataOpcodes[op] {
			continue
		}
		t.Errorf("opcode %s (0x%02X) is not classified: add it to legacyDataOpcodes or nonDataOpcodes in server/ring_legacy_refusal.go, or to ringOpcodes in this test", name, value)
	}
}

// TestTheOldClusterRefusalNamesRemoveNodeNotLeave: [the refusal of an old cluster opcode no
// longer names 'leave <node>' as the way to remove a node, because leave is refused in ring
// mode; it names 'remove-node <node>', which works for a node that is down or dead]. Red: the
// text still says 'leave <node>' to remove one. BREAK: keep the old sentence.
func TestTheOldClusterRefusalNamesRemoveNodeNotLeave(t *testing.T) {
	text := ErrOldClusterOpcode.Error()
	if !strings.Contains(text, "'remove-node <node>'") || strings.Contains(text, "'leave <node>'") {
		t.Fatalf("the refusal is %q, want it to name 'remove-node <node>' and not 'leave <node>'", text)
	}
}
