package wire

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The alter_cluster contract, written as raw BSON so the test does not depend on the codec it
// checks.
const (
	r1CmdAlterCluster             = "alter_cluster"
	r1ClassAlterCluster RingClass = 0xFE
)

// r1Gate admits every ask unless denyCluster is set, which refuses the alter_cluster class, and records
// the asks so the test sees which class and database the handler asked for.
type r1Gate struct {
	mu          sync.Mutex
	denyCluster bool
	asked       []RingAccess
}

func (g *r1Gate) Authorize(_ context.Context, access RingAccess) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.asked = append(g.asked, access)
	if g.denyCluster && access.Class == r1ClassAlterCluster {
		return errU70NoGrant
	}
	return nil
}

// TestAlterClusterStaleReadsOverTheWire: alter_cluster {set: {stale_reads: <bool>}} commits the
// setting and answers the value after the commit with what it was, the default and the source; a key that
// alter cluster does not change, a value that is not a boolean and the reset form are refused naming the
// statement that works; a session without cluster-manager on every database is refused PERMISSION_DENIED, and
// the handler asks for class 0xFE with no database. [BREAK: the decoder accepts a non-boolean, or
// heartbeat_ms]
func TestAlterClusterStaleReadsOverTheWire(t *testing.T) {
	node, _ := u30iFresh(t)
	gate := &r1Gate{}
	handler, err := NewRingHandler(node, u66Next, gate)
	if err != nil {
		t.Fatal(err)
	}
	send := func(request bson.D) *transport.Frame {
		t.Helper()
		body, err := bson.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), body))
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	set := func(members ...bson.E) bson.D {
		return bson.D{{Key: "cmd", Value: r1CmdAlterCluster}, {Key: "set", Value: bson.D(members)}}
	}
	refused := func(name string, frame *transport.Frame, code cluster.Code, wants ...string) {
		t.Helper()
		if frame.Opcode != transport.OpError {
			t.Fatalf("%s was answered with opcode %v, want a refusal", name, frame.Opcode)
		}
		refusal, err := DecodeRingError(frame.Payload)
		if err != nil {
			t.Fatalf("%s: the refusal does not decode: %v", name, err)
		}
		if refusal.Code != code {
			t.Fatalf("%s was refused %v (%s), want %v", name, refusal.Code, refusal.Message, code)
		}
		for _, want := range wants {
			if !strings.Contains(refusal.Message, want) {
				t.Errorf("%s: the refusal %q does not say %q", name, refusal.Message, want)
			}
		}
	}
	answered := func(on, was bool) {
		t.Helper()
		frame := send(set(bson.E{Key: "stale_reads", Value: on}))
		if frame.Opcode != transport.OpRingReply {
			refusal, _ := DecodeRingError(frame.Payload)
			t.Fatalf("alter_cluster stale_reads %v was answered with opcode %v: %+v", on, frame.Opcode, refusal)
		}
		if _, err := DecodeRingAdminReply(frame.Payload); err != nil {
			t.Fatalf("the alter_cluster reply is refused by the strict decoder: %v", err)
		}
		reply := bson.Raw(frame.Payload)
		if cmd := reply.Lookup("cmd").StringValue(); cmd != r1CmdAlterCluster {
			t.Errorf("reply cmd %q", cmd)
		}
		if id := reply.Lookup("node_id").StringValue(); id != node.Identity().ID {
			t.Errorf("reply node_id %q, want %q", id, node.Identity().ID)
		}
		if seq := reply.Lookup("state_seq").Int64(); seq <= 0 || seq > node.State().StateSeq {
			t.Errorf("reply state_seq %d, want the applied state's (%d)", seq, node.State().StateSeq)
		}
		rows, err := reply.Lookup("settings").Array().Values()
		if err != nil || len(rows) != 1 {
			t.Fatalf("reply settings %v (%v), want one row", reply.Lookup("settings"), err)
		}
		row := rows[0].Document()
		source := "default"
		if on {
			source = "set"
		}
		if row.Lookup("key").StringValue() != "stale_reads" || row.Lookup("value").Boolean() != on || row.Lookup("was").Boolean() != was ||
			row.Lookup("default").Boolean() || row.Lookup("source").StringValue() != source {
			t.Errorf("reply row %s, want stale_reads value %v was %v default false source %s", row, on, was, source)
		}
		if node.State().Settings.StaleReads != on {
			t.Fatalf("after alter_cluster stale_reads %v the node applied %v", on, node.State().Settings.StaleReads)
		}
	}

	answered(true, false)
	answered(false, true)

	refused("a set of heartbeat_ms", send(set(bson.E{Key: "heartbeat_ms", Value: int64(100)})), cluster.CodeInvalidArgument,
		"heartbeat_ms", "stale_reads", "'alter cluster { stale_reads: on }'")
	refused("a set of a key that is no setting", send(set(bson.E{Key: "colour", Value: true})), cluster.CodeInvalidArgument,
		"colour", "is not a cluster setting", "'alter cluster { stale_reads: on }'")
	refused("stale_reads as an int32", send(set(bson.E{Key: "stale_reads", Value: int32(1)})), cluster.CodeInvalidArgument,
		"stale_reads takes on or off", "'alter cluster { stale_reads: on }'")
	refused("the reset form", send(bson.D{{Key: "cmd", Value: r1CmdAlterCluster}, {Key: "reset", Value: bson.A{"stale_reads"}}}), cluster.CodeInvalidArgument,
		"reset", "not available yet", "'alter cluster { stale_reads: off }'")
	if node.State().Settings.StaleReads {
		t.Fatal("a refused alter_cluster turned stale_reads on")
	}

	gate.mu.Lock()
	gate.denyCluster, gate.asked = true, nil
	gate.mu.Unlock()
	refused("a session without cluster-manager@*", send(set(bson.E{Key: "stale_reads", Value: true})), cluster.CodePermissionDenied,
		"alter cluster", "cluster-manager@*", "Nothing was done", "'grant role cluster-manager@* to <user>'")
	if node.State().Settings.StaleReads {
		t.Fatal("a denied alter_cluster turned stale_reads on")
	}
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if len(gate.asked) != 1 || gate.asked[0] != (RingAccess{Class: r1ClassAlterCluster}) {
		t.Fatalf("the handler asked %+v, want one ask for class 0x%02x with no database (cluster-manager on every database)", gate.asked, r1ClassAlterCluster)
	}
}

// TestDescribeNodeShowsStaleReads: describe_node carries stale_reads true once it is committed on, and
// leaves the member out while it is off, so a reply every earlier build sent keeps its bytes and a
// driver's pinned vectors stay true.
func TestDescribeNodeShowsStaleReads(t *testing.T) {
	node, _ := u30iFresh(t)
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	describe := func() bson.Raw {
		t.Helper()
		body, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminDescribeNode}})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), body))
		if err != nil || frame.Opcode != transport.OpRingReply {
			t.Fatalf("describe_node answered %v, %v", frame, err)
		}
		if _, err := DecodeRingAdminReply(frame.Payload); err != nil {
			t.Fatalf("the describe_node reply is refused by the strict decoder: %v", err)
		}
		return bson.Raw(frame.Payload)
	}
	if _, err := describe().LookupErr("stale_reads"); err == nil {
		t.Fatal("describe_node writes stale_reads while it is off; it is left out, as every earlier build sent the reply")
	}
	if err := node.SetBoolSetting(context.Background(), "stale_reads", true); err != nil {
		t.Fatal(err)
	}
	value, err := describe().LookupErr("stale_reads")
	if err != nil || !value.Boolean() {
		t.Fatalf("describe_node after stale_reads was committed on carries stale_reads %v (%v), want true", value, err)
	}
}
