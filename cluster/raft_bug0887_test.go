package cluster

import (
	"errors"
	"testing"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
)

// TestBUG0887RaftTransportRefusesPipelining pins the BUG-0887 fix: OpenRaft builds the
// library transport with MaxRPCsInFlight 1, so AppendEntriesPipeline returns
// ErrPipelineReplicationNotSupported and the pipelined replication path (whose stalled
// decoder leaves Raft.Close waiting forever on the sender goroutine) is never entered.
func TestBUG0887RaftTransportRefusesPipelining(t *testing.T) {
	link := answerAgeLink(t, "n1")
	t.Cleanup(func() {
		if err := link.Close(); err != nil {
			t.Errorf("closing the stream layer: %v", err)
		}
	})
	conf := hraft.DefaultConfig()
	conf.Logger = hclog.NewNullLogger()
	sender := newRaftTransport(link, conf)
	t.Cleanup(func() {
		if err := sender.Close(); err != nil {
			t.Errorf("closing the transport: %v", err)
		}
	})
	if _, err := sender.AppendEntriesPipeline("n2", hraft.ServerAddress("127.0.0.1:1")); !errors.Is(err, hraft.ErrPipelineReplicationNotSupported) {
		t.Fatalf("AppendEntriesPipeline answered %v, want ErrPipelineReplicationNotSupported: BUG-0887's pipelined replication path is enabled", err)
	}
}
