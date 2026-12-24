package ringclient

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestU83DescribeNodeReachesTheCaller: [GUARD the request is describe_node with no other
// member, every member of the reply comes back typed, the host part is nil when the server sent
// none, and a refusal (an older server) is the server's *Error].
func TestU83DescribeNodeReachesTheCaller(t *testing.T) {
	host := &wire.RingAdminHost{CPUs: 4, HostCPUs: 16, Load: &wire.RingAdminLoad{One: 1, Five: 2, Fifteen: 3},
		MemUsed: 5, MemTotal: 9, MemSource: "cgroup", Process: &wire.RingAdminProcess{Used: 2, Limit: 8}}
	withHost := true
	older := false
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != wire.AdminDescribeNode {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		if older {
			conn.refuse(frame, cluster.CodeInvalidArgument, `cmd "describe_node" is not an admin command`)
			return
		}
		node := wire.RingAdminNode{NodeID: "node-a", Version: "1.1.0-dev", UptimeMS: 61000, MemberState: "active", Members: 4, Voters: 3,
			Epoch: 7, Leader: "node-b", DefaultRF: 2, Serving: wire.ServingNoQuorum}
		if withHost {
			node.Host = host
		}
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, Node: &node})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeNode(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if got.NodeID != "node-a" || got.Version != "1.1.0-dev" || got.UptimeMS != 61000 || got.MemberState != "active" || got.Members != 4 || got.Voters != 3 ||
		got.Epoch != 7 || got.Leader != "node-b" || got.DefaultRF != 2 || got.Serving != "no_quorum" {
		t.Fatalf("DescribeNode gave %+v", got)
	}
	if got.Host == nil || got.Host.CPUs != 4 || got.Host.HostCPUs != 16 || got.Host.Load == nil || *got.Host.Load != (Load{One: 1, Five: 2, Fifteen: 3}) ||
		got.Host.MemUsed != 5 || got.Host.MemTotal != 9 || got.Host.MemSource != "cgroup" || got.Host.Process == nil || *got.Host.Process != (ProcessMemory{Used: 2, Limit: 8}) {
		t.Fatalf("the host part came back as %+v", got.Host)
	}
	withHost = false
	if got, err := client.DescribeNode(testContext(t)); err != nil || got.Host != nil {
		t.Fatalf("a reply without host gave %+v, %v", got.Host, err)
	}
	older = true
	_, err = client.DescribeNode(testContext(t))
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument || !strings.Contains(refusal.Message, "is not an admin command") {
		t.Fatalf("an older server's refusal came back as %v", err)
	}
}

// TestU83AnAdminReplyToAnotherCommandIsRefused: [GUARD a reply whose cmd is not the request's
// is an error naming both, for describe_node and for a sibling command, never a nil dereference].
func TestU83AnAdminReplyToAnotherCommandIsRefused(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: wire.AdminShowDatabases, Databases: []wire.RingAdminDatabase{}})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.DescribeNode(testContext(t)); err == nil || !strings.Contains(err.Error(), "describe_node") || !strings.Contains(err.Error(), "show_databases") {
		t.Fatalf("DescribeNode on a show_databases reply gave %v", err)
	}
	if _, err := client.ShowBuckets(testContext(t), "app", PageRequest{}); err == nil || !strings.Contains(err.Error(), "show_buckets") {
		t.Fatalf("ShowBuckets on a show_databases reply gave %v", err)
	}
}

// TestDescribeNodeCarriesTheWaitingMembersThroughTheInRepoDecoder: a status reader must see
// whom the node waits for. The in-repo decoder reads the top-level waiting, waiting_for and
// waiting_left_ms beside catch_up, with catch_up.held already without the waiting pairs.
func TestDescribeNodeCarriesTheWaitingMembersThroughTheInRepoDecoder(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != wire.AdminDescribeNode {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		node := wire.RingAdminNode{NodeID: "node-a", Version: "1.1.0-dev", MemberState: "active", Members: 3, Voters: 3,
			Epoch: 4, Leader: "node-b", DefaultRF: 1, Serving: wire.ServingOK,
			CatchUp: &cluster.CatchUp{PairsBehind: 5, Held: 2, Seeding: 1, Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000}}
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, Node: &node})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeNode(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if got.CatchUp == nil || got.CatchUp.Waiting != 1357 || got.CatchUp.WaitingFor != "n1" || got.CatchUp.WaitingLeftMS != 520000 ||
		got.CatchUp.Held != 2 || got.CatchUp.PairsBehind != 5 || got.CatchUp.Seeding != 1 || !got.CatchUp.Checked {
		t.Fatalf("DescribeNode catch_up = %+v, want held 2 and waiting 1357 for n1", got.CatchUp)
	}
	if got.CatchUp.CaughtUp() {
		t.Fatal("a node waiting for n1 is not caught up")
	}
}
