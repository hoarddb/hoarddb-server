package wire_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-1186 dispatch 2: the ring path. A real client reaches a node through the ring handler, by field
// id, with a header it learned from describe. These tests send the frames a driver sends, to the node the
// test chooses, with the header the test chooses: one driver talks to one address, so "the header learned
// at n1, sent to n2" needs the frames themselves (spec section 9, seam S-4).

// bug1186Front is the ring handler of every node of a rig.
type bug1186Front struct {
	rig      bug1180Rig
	handlers map[string]transport.RequestHandler
	sent     atomic.Uint64
}

// bug1186Refused is a refusal frame, as a driver decodes it.
type bug1186Refused struct{ wire.RingError }

func (e *bug1186Refused) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

func newBug1186Front(t *testing.T, rig bug1180Rig) *bug1186Front {
	t.Helper()
	front := &bug1186Front{rig: rig, handlers: map[string]transport.RequestHandler{}}
	for _, id := range rig.c.IDs() {
		handler, err := wire.NewRingHandler(rig.c.Node(id), refuseNext, allowAll{})
		if err != nil {
			t.Fatal(err)
		}
		front.handlers[id] = handler
	}
	return front
}

// call sends one frame to node and returns the reply payload, or the refusal.
func (f *bug1186Front) call(ctx context.Context, node string, opcode transport.Opcode, payload []byte) ([]byte, error) {
	var id [16]byte
	id[0] = 0xB6
	for i, sent := 1, f.sent.Add(1); i < 9; i, sent = i+1, sent>>8 {
		id[i] = byte(sent)
	}
	frame, err := f.handlers[node](ctx, transport.NewFrameWithID(opcode, id, payload))
	if err != nil {
		return nil, err
	}
	if frame.Opcode != transport.OpRingReply {
		refusal, err := wire.DecodeRingError(frame.Payload)
		if err != nil {
			return nil, err
		}
		return nil, &bug1186Refused{refusal}
	}
	return frame.Payload, nil
}

func (f *bug1186Front) admin(ctx context.Context, node string, request wire.RingAdminRequest) (wire.RingAdminReply, error) {
	payload, err := wire.EncodeRingAdmin(request)
	if err != nil {
		return wire.RingAdminReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingAdmin, payload)
	if err != nil {
		return wire.RingAdminReply{}, err
	}
	return wire.DecodeRingAdminReply(reply)
}

// describe is describe_bucket of the rig's bucket through node: the header a client would hold.
func (f *bug1186Front) describe(ctx context.Context, node string) (wire.RingAdminReply, error) {
	return f.admin(ctx, node, wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: bug1180DB, Bucket: f.rig.bucket})
}

func (f *bug1186Front) mustDescribe(t *testing.T, node string) wire.RingAdminReply {
	t.Helper()
	header, err := f.describe(context.Background(), node)
	if err != nil {
		t.Fatalf("describe through %s: %v", node, err)
	}
	return header
}

func (f *bug1186Front) keyed(ctx context.Context, node string, request wire.RingKeyedRequest) (wire.RingReply, error) {
	payload, err := wire.EncodeRingKeyed(request)
	if err != nil {
		return wire.RingReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingKeyed, payload)
	if err != nil {
		return wire.RingReply{}, err
	}
	return wire.DecodeRingReply(reply)
}

func (f *bug1186Front) batch(ctx context.Context, node string, ops []cluster.Op) (wire.RingReply, error) {
	payload, err := wire.EncodeRingBatch(wire.RingBatchRequest{Ops: ops})
	if err != nil {
		return wire.RingReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingBatch, payload)
	if err != nil {
		return wire.RingReply{}, err
	}
	return wire.DecodeRingReply(reply)
}

func (f *bug1186Front) getMany(ctx context.Context, node string, reads []wire.RingRead) (wire.RingReply, error) {
	payload, err := wire.EncodeRingGetMany(wire.RingGetManyRequest{Reads: reads})
	if err != nil {
		return wire.RingReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingGetMany, payload)
	if err != nil {
		return wire.RingReply{}, err
	}
	return wire.DecodeRingReply(reply)
}

// bug1186FieldID is the id header gives field name.
func bug1186FieldID(t *testing.T, header wire.RingAdminReply, name string) uint16 {
	t.Helper()
	for _, field := range header.Fields {
		if field.Name == name {
			return field.ID
		}
	}
	t.Fatalf("the header (declaration version %d) has no field %q: %+v", header.DeclVersion, name, header.Fields)
	return 0
}

func bug1186EncID(t *testing.T, id string) []byte {
	t.Helper()
	encoded, err := store.EncodeComponent(id)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// bug1186Insert is the insert a driver builds from header: document id with one string field.
func bug1186Insert(t *testing.T, header wire.RingAdminReply, id, field string) cluster.Op {
	t.Helper()
	return cluster.Op{Class: cluster.OpInsert, BucketID: header.BucketID, DeclVersion: header.DeclVersion, SchemaVersionSeen: header.SchemaVersionSeen,
		EncID: bug1186EncID(t, id), IDValue: bug1186Typed(t, id), Fields: []cluster.FieldOp{{FieldID: bug1186FieldID(t, header, field), Value: bug1186Typed(t, "v")}}}
}

// bug1186Typed is text as a field value travels: the BSON type byte, then the value.
func bug1186Typed(t *testing.T, text string) []byte {
	t.Helper()
	kind, raw, err := bson.MarshalValue(text)
	if err != nil {
		t.Fatal(err)
	}
	return append([]byte{byte(kind)}, raw...)
}

// requireWaitsForNode requires the request behind done to be waiting for node: it must not answer before
// node has asked the cluster for its position (an ask since before), nor between that ask and now.
func requireWaitsForNode(t *testing.T, node *wire.Node, before int64, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for node.ReadIndexAsks() <= before {
		select {
		case err := <-done:
			t.Fatalf("the request was answered by a node that is behind, with no ask for the cluster's position: %v", err)
		case <-time.After(time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("the request neither answered nor started a read-index ask in 10s")
		}
	}
	select {
	case err := <-done:
		t.Fatalf("the request finished while the node was held: %v", err)
	default:
	}
}

func bug1186Get(t *testing.T, header wire.RingAdminReply, id string) wire.RingRead {
	t.Helper()
	return wire.RingRead{Class: wire.RingClassGet, BucketID: header.BucketID, DeclVersion: header.DeclVersion, SchemaVersionSeen: header.SchemaVersionSeen, EncID: bug1186EncID(t, id)}
}

// bug1186Holds are the two ways an entry node is behind an acknowledged alter.
var bug1186Holds = []struct {
	name string
	hold bug1186Hold
}{{"bump not applied", bug1186HoldApply}, {"bump applied and not published", bug1186HoldPublish}}

// requireRefusal fails unless err is a refusal with code whose message has every want.
func requireRefusal(t *testing.T, what string, err error, code cluster.Code, wants ...string) {
	t.Helper()
	var refused *bug1186Refused
	if !errors.As(err, &refused) || refused.Code != code {
		t.Fatalf("%s: want %s, got %v", what, code, err)
	}
	for _, want := range wants {
		if !strings.Contains(refused.Message, want) {
			t.Errorf("%s: the refusal lacks %q: %s", what, want, refused.Message)
		}
	}
}

// bug1186Spacing is the least time between two read-index rounds the refusal path starts on one node.
const bug1186Spacing = 10 * time.Millisecond

const bug1186AheadText = "newer than any the cluster has committed"

// TestRingClientAheadOfEntryNode (R2): a client learned the header at the alter node after the alter was
// acknowledged and writes through a node that is behind. The invariant (I-1): the write is never refused
// SCHEMA_NOT_CURRENT because the entry node had not applied or published that alter; it waits for the
// node and is applied once. Red on unfixed next: SCHEMA_NOT_CURRENT at once, 2 of 2 rows.
// [BREAK M13: the "above" branch of admitIn removed]
func TestRingClientAheadOfEntryNode(t *testing.T) {
	for i, row := range bug1186Holds {
		t.Run(row.name, func(t *testing.T) {
			rig := newBug1180Rig(t)
			rig.c.AwaitConverged(10 * time.Second)
			front := newBug1186Front(t, rig)
			entry := rig.c.Node(rig.owner)
			field := fmt.Sprintf("Ah%dq", i)
			release := rig.alterBehindEntry(t, row.hold, rig.owner, field)
			header := front.mustDescribe(t, rig.leaderID)
			before := entry.ReadIndexAsks()
			done := bug1186Async(func() error {
				_, err := front.keyed(context.Background(), rig.owner, wire.RingKeyedRequest{Op: bug1186Insert(t, header, "ahead", field)})
				return err
			})
			requireWaitsForNode(t, entry, before, done)
			release()
			if err := <-done; err != nil {
				t.Fatalf("the write with the alter node's header through the node that was behind: %v", err)
			}
			if asks := entry.ReadIndexAsks() - before; asks != 1 {
				t.Errorf("the write cost %d read-index asks, want 1", asks)
			}
			doc, err := entry.Get(context.Background(), bug1180DB, rig.bucket, "ahead")
			if err != nil {
				t.Fatalf("the write answered and the document is not there: %v", err)
			}
			if value, ok := bson.Raw(doc.Body).Lookup(field).StringValueOK(); !ok || value != "v" {
				t.Errorf("the document holds %s = %q (%v), want the value written under the new field: %s", field, value, ok, bson.Raw(doc.Body))
			}
			// Applied once: the same insert again is the duplicate, not a second document.
			_, err = front.keyed(context.Background(), rig.owner, wire.RingKeyedRequest{Op: bug1186Insert(t, front.mustDescribe(t, rig.owner), "ahead", field)})
			if err == nil {
				t.Error("a second insert of the same id was accepted: the first was not applied as a document")
			}
		})
	}
}

// TestRingReadsAheadOfEntryNode (R3): the same client, for a store read by id, a batch and a get-many.
// The store read is never refused as an undeclared field id; each frame costs one read-index ask, and
// every operation after the first is judged by the table the catch-up brought (the frame's memo holds
// the new bucket). Red on unfixed next: the store read is FIELD_TYPE, the batch SCHEMA_NOT_CURRENT.
// [BREAK M14: the memo keeps the old bucket after the catch-up]
func TestRingReadsAheadOfEntryNode(t *testing.T) {
	const operations = 8
	frames := []struct {
		name string
		send func(t *testing.T, front *bug1186Front, header wire.RingAdminReply) error
	}{
		{"store read by id", func(t *testing.T, front *bug1186Front, header wire.RingAdminReply) error {
			read := bug1186Get(t, header, "warm")
			read.Class, read.FieldID = wire.RingClassStoreCount, bug1186FieldID(t, header, "Queueq")
			_, err := front.keyed(context.Background(), front.rig.owner, wire.RingKeyedRequest{Read: &read})
			return err
		}},
		{"batch", func(t *testing.T, front *bug1186Front, header wire.RingAdminReply) error {
			// The documents fall on all three owners: the owner side of this lag is BUG-1188 part 2.
			ops := make([]cluster.Op, operations)
			for i := range ops {
				ops[i] = bug1186Insert(t, header, fmt.Sprintf("batch%d", i), "Textq")
			}
			reply, err := front.batch(context.Background(), front.rig.owner, ops)
			if err != nil {
				return err
			}
			for i, answer := range reply.Answers {
				if answer.Error != nil {
					return fmt.Errorf("operation %d: %s: %s", i, answer.Error.Code, answer.Error.Message)
				}
			}
			return nil
		}},
		{"get-many", func(t *testing.T, front *bug1186Front, header wire.RingAdminReply) error {
			reads := make([]wire.RingRead, operations)
			for i := range reads {
				reads[i] = bug1186Get(t, header, fmt.Sprintf("many%d", i))
			}
			reply, err := front.getMany(context.Background(), front.rig.owner, reads)
			if err != nil {
				return err
			}
			for i, answer := range reply.Answers {
				if answer.Error != nil {
					return fmt.Errorf("key %d: %s: %s", i, answer.Error.Code, answer.Error.Message)
				}
			}
			return nil
		}},
	}
	for _, frame := range frames {
		t.Run(frame.name, func(t *testing.T) {
			rig := newBug1180Rig(t)
			rig.c.AwaitConverged(10 * time.Second)
			front := newBug1186Front(t, rig)
			entry := rig.c.Node(rig.owner)
			// The document whose store the read counts, written before the alter.
			if _, err := front.keyed(context.Background(), rig.owner, wire.RingKeyedRequest{Op: bug1186Insert(t, front.mustDescribe(t, rig.owner), "warm", "name")}); err != nil {
				t.Fatal(err)
			}
			rig.c.AwaitConverged(10 * time.Second)
			// The alter the entry node is behind adds the fields the frames name.
			release := rig.alterBehind(t, bug1186HoldApply, rig.owner, func() error {
				_, err := rig.leader.AlterBucket(context.Background(), bug1180DB, rig.bucket, wire.AlterChange{Add: []wire.FieldEntry{
					{Name: "Queueq", Type: "fifoStore"}, {Name: "Textq", Type: "string"}}})
				return err
			})
			header := front.mustDescribe(t, rig.leaderID)
			before := entry.ReadIndexAsks()
			done := bug1186Async(func() error { return frame.send(t, front, header) })
			requireWaitsForNode(t, entry, before, done)
			release()
			if err := <-done; err != nil {
				t.Fatalf("%s with the alter node's header through the node that was behind: %v", frame.name, err)
			}
			if asks := entry.ReadIndexAsks() - before; asks != 1 {
				t.Errorf("the frame cost %d read-index asks, want 1", asks)
			}
		})
	}
}

// TestRingClientBehindEntryNode (R4): the client is the stale one. Its write is refused
// SCHEMA_NOT_CURRENT at once with the existing text and no read-index ask; after one describe the same
// write succeeds. [BREAK M15: a catch-up on any version difference]
func TestRingClientBehindEntryNode(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	old := front.mustDescribe(t, rig.coordinator)
	if err := rig.addField(ctx, rig.leader, "Newq"); err != nil {
		t.Fatal(err)
	}
	rig.c.AwaitConverged(10 * time.Second)
	rig.c.Await("the entry node publishes the alter", 10*time.Second, func() bool {
		return front.mustDescribe(t, rig.coordinator).DeclVersion > old.DeclVersion
	})
	before := entry.ReadIndexAsks()
	_, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, old, "behind", "name")})
	requireRefusal(t, "a write with the old header", err, cluster.CodeSchemaNotCurrent, "changed after this client read it", "Nothing was written")
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("refusing a stale client cost %d read-index asks, want 0", asks)
	}
	fresh := front.mustDescribe(t, rig.coordinator)
	if _, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, fresh, "behind", "name")}); err != nil {
		t.Fatalf("the same write after one describe: %v", err)
	}
}

// TestRingDeclaredFieldStartsNoRound (T6, ring row): keyed writes and reads whose header version equals
// the node's start no read-index round (I-4). [BREAK M6, M15: a catch-up on every request]
func TestRingDeclaredFieldStartsNoRound(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	header := front.mustDescribe(t, rig.coordinator)
	const requests = 1000
	before := entry.ReadIndexAsks()
	for i := range requests {
		id := fmt.Sprintf("r%d", i)
		if _, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, header, id, "name")}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		read := bug1186Get(t, header, id)
		if _, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Read: &read}); err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
	}
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("%d keyed requests with the node's own header version started %d read-index asks, want 0", 2*requests, asks)
	}
}

// TestForgedHeaderFrameCostsOneRound (T7, forged rows): a header version above any the cluster committed.
// A lone request, a batch of 64 operations and a get-many of 64 keys each cost exactly one read-index
// ask, and every operation is answered SCHEMA_NOT_CURRENT with the text that says the client is ahead of
// the cluster, never the "changed after this client read it" text and never a served read.
// [BREAK M16: the per-frame memo of the catch-up removed]
func TestForgedHeaderFrameCostsOneRound(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	header := front.mustDescribe(t, rig.coordinator)
	real := header.DeclVersion
	header.DeclVersion += 1000
	wants := []string{bug1186AheadText, fmt.Sprintf("declaration version %d", header.DeclVersion), fmt.Sprintf("version %d is in force", real),
		bug1180DB + "." + rig.bucket, "Nothing was done", fmt.Sprintf("'describe bucket %s in %s'", rig.bucket, bug1180DB)}
	const operations = 64
	answered := func(t *testing.T, what string, reply wire.RingReply, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if len(reply.Answers) != operations {
			t.Fatalf("%s: %d answers, want %d", what, len(reply.Answers), operations)
		}
		served, other := 0, 0
		for i, answer := range reply.Answers {
			switch {
			case answer.Error == nil:
				served++
			case answer.Error.Code != cluster.CodeSchemaNotCurrent || !strings.Contains(answer.Error.Message, bug1186AheadText):
				if other++; other == 1 {
					t.Errorf("%s: operation %d answered %s: %s", what, i, answer.Error.Code, answer.Error.Message)
				}
			default:
				requireRefusal(t, fmt.Sprintf("%s: operation %d", what, i), &bug1186Refused{*answer.Error}, cluster.CodeSchemaNotCurrent, wants...)
			}
		}
		if served != 0 || other != 0 {
			t.Errorf("%s: %d of %d operations were served under a header no declaration has and %d got another answer; want every one told the client is ahead of the cluster",
				what, served, operations, other)
		}
	}
	t.Run("lone write", func(t *testing.T) {
		before := entry.ReadIndexAsks()
		_, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, header, "forged", "name")})
		requireRefusal(t, "a lone write", err, cluster.CodeSchemaNotCurrent, wants...)
		if asks := entry.ReadIndexAsks() - before; asks != 1 {
			t.Errorf("a lone forged write cost %d read-index asks, want 1", asks)
		}
	})
	t.Run("lone read", func(t *testing.T) {
		before := entry.ReadIndexAsks()
		read := bug1186Get(t, header, "forged")
		_, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Read: &read})
		requireRefusal(t, "a lone read", err, cluster.CodeSchemaNotCurrent, wants...)
		if asks := entry.ReadIndexAsks() - before; asks != 1 {
			t.Errorf("a lone forged read cost %d read-index asks, want 1", asks)
		}
	})
	t.Run("batch", func(t *testing.T) {
		ops := make([]cluster.Op, operations)
		for i := range ops {
			ops[i] = bug1186Insert(t, header, fmt.Sprintf("forged%d", i), "name")
		}
		before := entry.ReadIndexAsks()
		reply, err := front.batch(ctx, rig.coordinator, ops)
		answered(t, "batch", reply, err)
		if asks := entry.ReadIndexAsks() - before; asks != 1 {
			t.Errorf("a batch of %d forged operations cost %d read-index asks, want 1", operations, asks)
		}
	})
	t.Run("get-many", func(t *testing.T) {
		reads := make([]wire.RingRead, operations)
		for i := range reads {
			reads[i] = bug1186Get(t, header, fmt.Sprintf("forged%d", i))
		}
		before := entry.ReadIndexAsks()
		reply, err := front.getMany(ctx, rig.coordinator, reads)
		answered(t, "get-many", reply, err)
		if asks := entry.ReadIndexAsks() - before; asks != 1 {
			t.Errorf("a get-many of %d forged keys cost %d read-index asks, want 1", operations, asks)
		}
	})
}

// bug1186HasField reports whether a describe reply lists field name.
func bug1186HasField(reply wire.RingAdminReply, name string) bool {
	for _, field := range reply.Fields {
		if field.Name == name {
			return true
		}
	}
	return false
}

// TestDescribeIsCurrent (R6): describe_bucket through a node that is behind an acknowledged alter waits
// for the node and answers with the new field (I-2); the in-process twin, Node.ClientBucket, does too.
// Red on unfixed next: both answer at once without the field, 4 of 4 rows.
// [BREAK M12: the catch-up removed from describe]
func TestDescribeIsCurrent(t *testing.T) {
	for i, row := range bug1186Holds {
		t.Run(row.name, func(t *testing.T) {
			rig := newBug1180Rig(t)
			rig.c.AwaitConverged(10 * time.Second)
			front := newBug1186Front(t, rig)
			entry := rig.c.Node(rig.owner)
			field := fmt.Sprintf("Ds%dq", i)
			release := rig.alterBehindEntry(t, row.hold, rig.owner, field)
			before := entry.ReadIndexAsks()
			var described wire.RingAdminReply
			var client wire.ClientBucket
			describe := bug1186Async(func() (err error) {
				described, err = front.describe(context.Background(), rig.owner)
				return err
			})
			inProcess := bug1186Async(func() (err error) {
				client, err = entry.ClientBucket(context.Background(), bug1180DB, rig.bucket)
				return err
			})
			requireWaitsForNode(t, entry, before, describe)
			select {
			case err := <-inProcess:
				t.Fatalf("ClientBucket finished while the node was held: %v", err)
			default:
			}
			release()
			if err := <-describe; err != nil {
				t.Fatalf("describe through the node that was behind: %v", err)
			}
			if err := <-inProcess; err != nil {
				t.Fatalf("ClientBucket on the node that was behind: %v", err)
			}
			if !bug1186HasField(described, field) {
				t.Errorf("describe answered without %s, which the alter acknowledged: version %d, %+v", field, described.DeclVersion, described.Fields)
			}
			if _, has := client.FieldIDs[field]; !has || client.DeclVersion != described.DeclVersion {
				t.Errorf("ClientBucket answered version %d with fields %v, want %s at version %d", client.DeclVersion, client.FieldIDs, field, described.DeclVersion)
			}
		})
	}
}

// TestDescribeOnMinorityAnswersAtOnce (R6): a node that cannot see a voter majority describes from its
// own table, at once, with no read-index ask and no NO_QUORUM, as it did before (a NO_QUORUM describe
// would be resent by the driver for its whole request timeout).
// [BREAK M18: describe returns the catch-up's NO_QUORUM]
func TestDescribeOnMinorityAnswersAtOnce(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	front.mustDescribe(t, rig.coordinator)
	rig.c.Pause(rig.coordinator)
	t.Cleanup(rig.c.Heal)
	rig.c.Await("the cut-off node loses its majority", 30*time.Second, entry.QuorumLost)
	before := entry.ReadIndexAsks()
	began := time.Now()
	described, err := front.describe(context.Background(), rig.coordinator)
	if err != nil {
		t.Fatalf("describe on a node without a majority: %v", err)
	}
	if !bug1186HasField(described, "name") {
		t.Errorf("the answer is not the node's own table: %+v", described.Fields)
	}
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("describe on a node without a majority started %d read-index asks, want 0", asks)
	}
	if took := time.Since(began); took > time.Second {
		t.Errorf("describe on a node without a majority took %v, want an answer at once", took)
	}
	if _, err := entry.ClientBucket(context.Background(), bug1180DB, rig.bucket); err != nil {
		t.Errorf("ClientBucket on a node without a majority: %v", err)
	}
}

// TestDescribeHeldPastBoundAnswersOwnTable (R6): describe is best effort. A node that cannot catch up
// inside the bound answers from its own table and never fails for that reason.
// [BREAK M18b: describe returns the catch-up's UNAVAILABLE]
func TestDescribeHeldPastBoundAnswersOwnTable(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	rig.alterBehindEntry(t, bug1186HoldPublish, rig.owner, "Slowq")
	described, err := front.describe(context.Background(), rig.owner)
	if err != nil {
		t.Fatalf("describe through a node that stays behind: %v", err)
	}
	if bug1186HasField(described, "Slowq") || !bug1186HasField(described, "name") {
		t.Errorf("want the node's own table (name, without Slowq), got %+v", described.Fields)
	}
}

// TestDescribeCommittedWaitsForPublish (R6): the answer of a create or alter that has committed waits for
// the node to publish the committed schema version, with no read-index ask, and shows the result. Past
// the bound it says the statement was committed and must not be run again, tagged unknown.
// Red on unfixed next: it answers at once with the table before the alter.
// [BREAK M19: describeCommitted answers with the read text; M19b: the publish wait removed]
func TestDescribeCommittedWaitsForPublish(t *testing.T) {
	t.Run("released", func(t *testing.T) {
		rig := newBug1180Rig(t)
		rig.c.AwaitConverged(10 * time.Second)
		entry := rig.c.Node(rig.owner)
		release := rig.alterBehindEntry(t, bug1186HoldPublish, rig.owner, "Cmq")
		before := entry.ReadIndexAsks()
		var described wire.RingAdminReply
		done := bug1186Async(func() (err error) {
			described, err = entry.DescribeCommittedForTest(context.Background(), wire.AdminAlterBucket, bug1180DB, rig.bucket)
			return err
		})
		// The wait makes no ask a test could observe, so "it waits" is "no answer while held" for a
		// time many times the wait's own poll.
		select {
		case err := <-done:
			t.Fatalf("the answer of the committed alter did not wait for the publish: %v, %+v", err, described.Fields)
		case <-time.After(150 * time.Millisecond):
		}
		release()
		if err := <-done; err != nil {
			t.Fatalf("the answer of the committed alter after the publish: %v", err)
		}
		if !bug1186HasField(described, "Cmq") {
			t.Errorf("the answer lacks Cmq, which the committed alter added: %+v", described.Fields)
		}
		if asks := entry.ReadIndexAsks() - before; asks != 0 {
			t.Errorf("the answer of a committed alter started %d read-index asks, want 0", asks)
		}
	})
	t.Run("past the bound", func(t *testing.T) {
		rig := newBug1180Rig(t)
		rig.c.AwaitConverged(10 * time.Second)
		entry := rig.c.Node(rig.owner)
		rig.alterBehindEntry(t, bug1186HoldPublish, rig.owner, "Cnq")
		_, err := entry.DescribeCommittedForTest(context.Background(), wire.AdminAlterBucket, bug1180DB, rig.bucket)
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("want UNAVAILABLE, got %v", err)
		}
		for _, want := range []string{"the alter of " + bug1180DB + "." + rig.bucket + " was committed", rig.owner + " is still publishing schema version",
			"Do not run the statement again", fmt.Sprintf("'describe bucket %s in %s'", rig.bucket, bug1180DB)} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the answer lacks %q: %v", want, err)
			}
		}
		for _, banned := range []string{"Nothing was read", "Run the command again", "is not declared"} {
			if strings.Contains(err.Error(), banned) {
				t.Errorf("the answer says %q, which is false of a committed statement: %v", banned, err)
			}
		}
		if word, tagged := wire.WriteOutcomeOf(err); !tagged || word != "unknown" {
			t.Errorf("the answer is tagged %q (tagged %v), want unknown", word, tagged)
		}
	})
}

// TestUndeclaredLoopIsPaced (D1 review F6): a client that loops on a truly undeclared field, or on a
// header version no declaration has, one request after another, starts at most one read-index round per
// pacing interval on the entry node, whatever its request rate. Every answer stays true.
// [BREAK F6: the pacing removed from the refusal path's ask]
func TestUndeclaredLoopIsPaced(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	forged := front.mustDescribe(t, rig.coordinator)
	forged.DeclVersion += 1000
	loops := map[string]func(i int) error{
		"by name": func(i int) error {
			_, err := entry.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("p%d", i)}, {Key: "Nopeq", Value: "v"}})
			return err
		},
		"forged header": func(i int) error {
			_, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, forged, fmt.Sprintf("p%d", i), "name")})
			return err
		},
	}
	for name, send := range loops {
		t.Run(name, func(t *testing.T) {
			const window = 400 * time.Millisecond
			before, began, refusals := entry.ReadIndexAsks(), time.Now(), 0
			for time.Since(began) < window {
				if err := send(refusals); err == nil {
					t.Fatal("a request that must be refused was accepted")
				}
				refusals++
			}
			elapsed := time.Since(began)
			asks := entry.ReadIndexAsks() - before
			allowed := int64(elapsed/bug1186Spacing) + 2
			t.Logf("%d serial refusals in %v started %d read-index asks (at most %d allowed)", refusals, elapsed, asks, allowed)
			if asks > allowed {
				t.Errorf("%d serial refusals in %v started %d read-index asks, want at most %d (one per %v)", refusals, elapsed, asks, allowed, bug1186Spacing)
			}
			if asks < 1 {
				t.Errorf("%d refusals started no read-index ask: none of them was checked against the cluster", refusals)
			}
		})
	}
}

// TestSlowReadIndexWithMajorityIsUnavailable (D1 review F7): the node sees a voter majority and its
// read-index ask does not answer inside the bound. The answer is UNAVAILABLE naming that, tagged
// not_applied on a write; it is not NO_QUORUM, whose text ("cannot see a majority") would be false, and
// not "not declared".
// [BREAK F7: the read index's own NO_QUORUM passed through when a majority is present]
func TestSlowReadIndexWithMajorityIsUnavailable(t *testing.T) {
	park := &bug1186Park{entered: make(chan struct{}), release: make(chan struct{})}
	rig := newBug1180RigWith(t, harness.Options{BeforeReadIndexAsk: park.hook})
	t.Cleanup(func() { close(park.release) })
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	forged := front.mustDescribe(t, rig.coordinator)
	forged.DeclVersion += 1000
	node := rig.coordinator
	park.node.Store(&node)
	_, err := front.keyed(context.Background(), rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, forged, "slow", "name")})
	if entry.QuorumLost() {
		t.Fatal("the node lost its majority during the test: the row needs a majority present")
	}
	requireRefusal(t, "a write whose catch-up got no read index", err, cluster.CodeUnavailable,
		rig.coordinator+" has not caught up with the cluster's committed schema yet", "it sees a voter majority", "got no answer", "Nothing was written")
	var refused *bug1186Refused
	if errors.As(err, &refused) {
		if refused.WriteOutcome != "not_applied" {
			t.Errorf("the refusal is tagged %q, want not_applied", refused.WriteOutcome)
		}
		for _, banned := range []string{"cannot see a majority", "is not declared"} {
			if strings.Contains(refused.Message, banned) {
				t.Errorf("the refusal says %q: %s", banned, refused.Message)
			}
		}
	}
}
