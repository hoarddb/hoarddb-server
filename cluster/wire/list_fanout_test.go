package wire_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

type listFanoutAllowAll struct{}

func (listFanoutAllowAll) Authorize(context.Context, wire.RingAccess) error { return nil }

func listFanoutNext(_ context.Context, frame *transport.Frame) (*transport.Frame, error) {
	return transport.NewFrameWithID(transport.OpError, frame.RequestID, []byte{5, 0, 0, 0, 0}), nil
}

// TestShowBucketsNamesASilentOwnerInsteadOfListingAShare is BUG-0765: a node that cannot reach an
// owner of the database's declarations must refuse, naming it, because the buckets it did read
// would look like the whole list.
func TestShowBucketsNamesASilentOwnerInsteadOfListingAShare(t *testing.T) {
	world := newCountWorld(t, 2, 0)
	t.Cleanup(wire.SetCountOwnerTimeoutForTest(2 * time.Second))
	world.c.Stall("n3", true)
	t.Cleanup(func() { world.c.Stall("n3", false) })
	handler, err := wire.NewRingHandler(world.c.Node("n1"), listFanoutNext, listFanoutAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminShowBuckets, Database: world.database})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{9}, payload))
	if err != nil {
		t.Fatal(err)
	}
	if frame.Opcode == transport.OpRingReply {
		t.Fatalf("show buckets with n3 silent answered a listing: %x", frame.Payload)
	}
	text := string(frame.Payload)
	for _, want := range []string{"n3", "did not answer within 2 s", "'nodes'", "Nothing was returned"} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal %q does not contain %q", text, want)
		}
	}
}
