package wire_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-1186 dispatch 3: the ring requests that name a field by its name (a projection, an expansion) are
// judged by the entry node's table, and a client's header can be at the node's version or absent, so the
// header cannot tell the node it is behind. The node catches up when its table lacks the name.

const bug1186FarBucket = "far"

func (f *bug1186Front) list(ctx context.Context, node string, request wire.RingListRequest) (wire.RingReply, error) {
	payload, err := wire.EncodeRingList(request)
	if err != nil {
		return wire.RingReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingList, payload)
	if err != nil {
		return wire.RingReply{}, err
	}
	return wire.DecodeRingReply(reply)
}

func (f *bug1186Front) count(ctx context.Context, node string, request wire.RingCountRequest) (wire.RingReply, error) {
	payload, err := wire.EncodeRingCount(request)
	if err != nil {
		return wire.RingReply{}, err
	}
	reply, err := f.call(ctx, node, transport.OpRingCount, payload)
	if err != nil {
		return wire.RingReply{}, err
	}
	return wire.DecodeRingReply(reply)
}

// bug1186ByNameCase is one ring request that names a field the entry node's table lacks. The request is
// built from header, the describe taken before the alter, so its version equals the entry node's.
type bug1186ByNameCase struct {
	name string
	// alterNear and alterFar are the fields the alter adds to the near bucket and to the far one.
	alterNear, alterFar string
	send                func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error
}

func bug1186ByNameCases() []bug1186ByNameCase {
	farExpand := func(near, field string) wire.RingReadOptions {
		return wire.RingReadOptions{Expand: []wire.RingExpandSpec{{Field: field, Database: bug1180DB, Bucket: bug1186FarBucket}}}
	}
	return []bug1186ByNameCase{
		{name: "get with fields", alterNear: "Gfq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			read := bug1186Get(t, header, "warm")
			read.Class, read.Fields = wire.RingClassGetFields, []string{near}
			reply, err := front.keyed(context.Background(), front.rig.owner, wire.RingKeyedRequest{Read: &read})
			return bug1186Found(reply, err)
		}},
		{name: "get-many with fields", alterNear: "Gmq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			reads := make([]wire.RingRead, 3)
			for i := range reads {
				reads[i] = bug1186Get(t, header, "warm")
				reads[i].Class, reads[i].Fields = wire.RingClassGetFields, []string{near}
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
		{name: "list with fields", alterNear: "Lfq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			_, err := front.list(context.Background(), front.rig.owner, wire.RingListRequest{Database: bug1180DB, Bucket: front.rig.bucket, Fields: []string{near}})
			return err
		}},
		{name: "get expanding a new near field", alterNear: "Xnq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			read := bug1186Get(t, header, "warm")
			read.Options = farExpand(near, near)
			reply, err := front.keyed(context.Background(), front.rig.owner, wire.RingKeyedRequest{Read: &read})
			return bug1186Found(reply, err)
		}},
		{name: "get expanding with a new far field", alterFar: "Xfq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			read := bug1186Get(t, header, "warm")
			read.Options = wire.RingReadOptions{Expand: []wire.RingExpandSpec{{Field: "name", Database: bug1180DB, Bucket: bug1186FarBucket, Fields: []string{far}}}}
			reply, err := front.keyed(context.Background(), front.rig.owner, wire.RingKeyedRequest{Read: &read})
			return bug1186Found(reply, err)
		}},
		{name: "list expanding with a new far where", alterFar: "Xwq", send: func(t *testing.T, front *bug1186Front, header wire.RingAdminReply, near, far string) error {
			where, err := bson.Marshal(bson.D{{Key: far, Value: "x"}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = front.list(context.Background(), front.rig.owner, wire.RingListRequest{Database: bug1180DB, Bucket: front.rig.bucket,
				Fields: []string{"name"}, Options: wire.RingReadOptions{Expand: []wire.RingExpandSpec{{Field: "name", Database: bug1180DB, Bucket: bug1186FarBucket, Fields: []string{far}, Where: where}}}})
			return err
		}},
	}
}

// bug1186Found is err, or an error when a get that must find the warm document did not.
func bug1186Found(reply wire.RingReply, err error) error {
	if err != nil {
		return err
	}
	if reply.Found == nil || !*reply.Found {
		return fmt.Errorf("the document written before the alter was not found")
	}
	return nil
}

// TestRingByNameThroughLaggingNode (R5): each request names a field the entry node has not yet applied
// (bump held) or published (publish held). The node waits for itself and answers; it never refuses the
// name as undeclared. Red on unfixed next: FIELD_TYPE "declares no field" or INVALID_ARGUMENT, at once.
// [BREAK M2: the ring caller catches up and keeps the old bucket]
func TestRingByNameThroughLaggingNode(t *testing.T) {
	for _, row := range bug1186Holds {
		for _, tc := range bug1186ByNameCases() {
			t.Run(row.name+"/"+tc.name, func(t *testing.T) {
				rig := newBug1180Rig(t)
				ctx := context.Background()
				if _, err := rig.leader.CreateBucket(ctx, bug1180DB, bug1186FarBucket, wire.Field{Name: "label", Type: "string"}); err != nil {
					t.Fatalf("creating the far bucket: %v", err)
				}
				rig.c.AwaitConverged(20 * time.Second)
				front := newBug1186Front(t, rig)
				entry := rig.c.Node(rig.owner)
				if _, err := rig.leader.Insert(ctx, bug1180DB, bug1186FarBucket, bson.D{{Key: "_id_", Value: "far1"}, {Key: "label", Value: "f"}}); err != nil {
					t.Fatalf("far document: %v", err)
				}
				warm := bug1186Insert(t, front.mustDescribe(t, rig.owner), "warm", "name")
				warm.Fields[0].Value = bug1186Typed(t, "far1")
				if _, err := front.keyed(ctx, rig.owner, wire.RingKeyedRequest{Op: warm}); err != nil {
					t.Fatalf("near document: %v", err)
				}
				rig.c.AwaitConverged(20 * time.Second)
				header := front.mustDescribe(t, rig.owner)
				release := rig.alterBehind(t, row.hold, rig.owner, func() error {
					if tc.alterNear != "" {
						if err := rig.addField(ctx, rig.leader, tc.alterNear); err != nil {
							return err
						}
					}
					if tc.alterFar != "" {
						_, err := rig.leader.AlterBucket(ctx, bug1180DB, bug1186FarBucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: tc.alterFar, Type: "string"}}})
						return err
					}
					return nil
				})
				before := entry.ReadIndexAsks()
				done := bug1186Async(func() error { return tc.send(t, front, header, tc.alterNear, tc.alterFar) })
				requireWaitsForNode(t, entry, before, done)
				release()
				if err := <-done; err != nil {
					t.Errorf("%s through the node that was behind, after it caught up: %v", tc.name, err)
				}
			})
		}
	}
}

// TestRingUndeclaredNameStaysRefused: a name no declaration has is refused with the true text after
// exactly one read-index round, and a declared name starts none. A get-many of 64 keys that all name it
// costs one round for the frame, not one per key.
// [BREAK: the frame's memo not passed to currentByName in serveGetMany; catch-up on every request]
func TestRingUndeclaredNameStaysRefused(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(20 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.coordinator)
	header := front.mustDescribe(t, rig.coordinator)
	if _, err := front.keyed(context.Background(), rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, header, "warm", "name")}); err != nil {
		t.Fatal(err)
	}
	fieldsRead := func(name string) wire.RingRead {
		read := bug1186Get(t, header, "warm")
		read.Class, read.Fields = wire.RingClassGetFields, []string{name}
		return read
	}

	before := entry.ReadIndexAsks()
	for range 20 {
		read := fieldsRead("name")
		if _, err := front.keyed(context.Background(), rig.coordinator, wire.RingKeyedRequest{Read: &read}); err != nil {
			t.Fatalf("a declared name: %v", err)
		}
	}
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("20 reads naming a declared field cost %d read-index asks, want 0", asks)
	}

	before = entry.ReadIndexAsks()
	read := fieldsRead("Nopeq")
	_, err := front.keyed(context.Background(), rig.coordinator, wire.RingKeyedRequest{Read: &read})
	requireRefusal(t, "get with an undeclared field", err, cluster.CodeFieldType, `field "Nopeq" is not declared in `+bug1180DB+"."+rig.bucket)
	if asks := entry.ReadIndexAsks() - before; asks != 1 {
		t.Errorf("a refused name cost %d read-index asks, want 1", asks)
	}

	before = entry.ReadIndexAsks()
	reads := make([]wire.RingRead, 64)
	for i := range reads {
		reads[i] = fieldsRead("Nopeq")
	}
	reply, err := front.getMany(context.Background(), rig.coordinator, reads)
	if err != nil {
		t.Fatal(err)
	}
	for i, answer := range reply.Answers {
		if answer.Error == nil || !strings.Contains(answer.Error.Message, `field "Nopeq" is not declared`) {
			t.Fatalf("key %d: want the true refusal, got %+v", i, answer)
		}
	}
	if asks := entry.ReadIndexAsks() - before; asks != 1 {
		t.Errorf("a get-many of 64 keys naming an undeclared field cost %d read-index asks, want 1", asks)
	}
}
