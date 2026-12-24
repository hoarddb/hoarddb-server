package ringclient

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestCreateMemoryDatabaseIsSentByTheClient: the client sends storage memory like any other word, and a disk word
// still goes out and comes back. [GUARD the client refusal this replaces]
func TestCreateMemoryDatabaseIsSentByTheClient(t *testing.T) {
	sent := 0
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		sent++
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 7, RF: 1, Storage: "disk"})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	asked, err := client.CreateDatabaseWithStorage(testContext(t), "cache", 1, "memory")
	if err != nil {
		t.Fatalf("a memory create must be sent, got %v", err)
	}
	if sent != 1 || asked.Storage != "disk" {
		// The fake server answers disk whatever was asked: what matters here is that the request went out.
		t.Fatalf("sent %d requests and got %+v, want the one request sent and the server's own answer returned", sent, asked)
	}
	info, err := client.CreateDatabaseWithStorage(testContext(t), "cache", 1, "disk")
	if err != nil || info != (DatabaseInfo{ID: 7, RF: 1, Storage: "disk"}) {
		t.Fatalf("disk create gave %+v, %v", info, err)
	}
}

// TestDescribeDatabaseReturnsStorageAndMemoryFigures: the storage word and the two memory
// figures of a memory database come back in DatabaseDescription.
func TestDescribeDatabaseReturnsStorageAndMemoryFigures(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, Name: "cache", DatabaseID: 7, RF: 1, Storage: "memory",
			MemoryBytes: 4096, MemoryCapBytes: 8192, Buckets: []wire.RingAdminListed{}})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	described, err := client.DescribeDatabase(testContext(t), "cache", PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if described.Storage != "memory" || described.MemoryBytes != 4096 || described.MemoryCapBytes != 8192 || described.ID != 7 {
		t.Fatalf("DescribeDatabase gave %+v", described)
	}
}
