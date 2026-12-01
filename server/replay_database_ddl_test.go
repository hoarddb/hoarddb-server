package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// pushToReceiver delivers entries to receiver as a replication push from
// source and fails the test unless the receiver accepts them.
func pushToReceiver(t *testing.T, receiver *testNode, source string, entries []ReplEntry) {
	t.Helper()
	core := receiver.server.core
	push, err := bson.Marshal(ReplPushRequest{Token: core.cluster.localToken(), FromNode: source, Entries: entries,
		Epoch: core.cluster.Epoch(), Stream: streamOf(t, core.cluster, source)})
	if err != nil {
		t.Fatalf("marshal replication push: %v", err)
	}
	respFrame, err := handleReplPush(context.Background(), transport.NewFrame(transport.OpReplPush, push), core)
	if err != nil {
		t.Fatalf("replication push: %v", err)
	}
	var resp ReplPushResponse
	if err := bson.Unmarshal(respFrame.Payload, &resp); err != nil {
		t.Fatalf("decode replication ack: %v", err)
	}
	if !resp.Success {
		t.Fatalf("the receiver refused the push: %s", resp.Error)
	}
}
