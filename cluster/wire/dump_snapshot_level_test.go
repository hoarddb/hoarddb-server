package wire

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestSnapshotReadRefusedBelowVersion8 is the mixed-version rule for FORWARD_READ's snapshot flag
// (bit 7 of the sub-kind), added inside level 8: a read through a dump snapshot is refused with
// RequireFeature's words at cluster version 7, at the entry before anything is read or forwarded,
// and at a member that receives the flag anyway. The refusal must be the version gate, not the
// "no such pin" refusal a level-7 node would also reach.
func TestSnapshotReadRefusedBelowVersion8(t *testing.T) {
	below := cluster.FeatureDumpSnapshot.Level - 1
	dir := filepath.Join(t.TempDir(), "ring")
	ru1Close(t, ru1MustOpen(t, dir, ru1Range(below, below, below), nil))
	node := ru1MustOpen(t, dir, ru1Range(below, cluster.StateLevel, below), nil)
	defer ru1Close(t, node)
	if got := node.raft.ClusterVersion(); got != below {
		t.Fatalf("PRECONDITION NOT REACHED: the node runs cluster version %d, want %d", got, below)
	}
	var gate *cluster.Error
	if !errors.As(cluster.RequireFeature(below, cluster.FeatureDumpSnapshot), &gate) {
		t.Fatal("RequireFeature does not refuse below the feature's level")
	}
	pinned := RingReadOptions{Snapshot: snapshotTestID}

	server := &ringServer{node: node, authz: u70AllowAll{}}
	_, err := server.read(context.Background(), bucketRef{}, RingRead{Class: RingClassGet, Options: pinned})
	var entry *cluster.Error
	if !errors.As(err, &entry) || entry.Code != gate.Code || entry.Message != gate.Message {
		t.Fatalf("a pinned get at the entry at cluster version %d answered %v, want the version refusal %q", below, err, gate.Message)
	}

	req := vouchedFrameRequest()
	req.Snapshot = snapshotTestID
	body, err := EncodeForwardReadBody(ForwardReadBody{Req: req})
	if err != nil {
		t.Fatalf("encoding a pinned FORWARD_READ: %v", err)
	}
	if body[0]&forwardReadSnapshot == 0 {
		t.Fatalf("PRECONDITION NOT REACHED: the pinned FORWARD_READ %x does not carry the snapshot flag", body)
	}
	frame := transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindForwardRead, Epoch: node.topology.Committed()}, Body: body}
	answer, err := node.serveData(context.Background(), transport.Handshake{NodeID: "n2"}, frame)
	if err != nil {
		t.Fatalf("serving a pinned FORWARD_READ at cluster version %d: %v", below, err)
	}
	if answer.Env.Kind != transport.KindForwardReadReply {
		t.Fatalf("FORWARD_READ answered kind 0x%02x, want FORWARD_READ_REPLY", answer.Env.Kind)
	}
	if want := EncodeForwardRefusal(gate); !bytes.Equal(answer.Body, want) {
		t.Fatalf("a pinned FORWARD_READ at cluster version %d answered %q, want the version refusal %q", below, answer.Body, want)
	}
}
