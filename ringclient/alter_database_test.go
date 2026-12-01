package ringclient

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAlterDatabaseSendsTheRaiseAndTypesTheReply: the request carries the database and the factor
// and nothing else, the reply comes back typed, and a refusal is the server's *Error with its code.
// [BREAK: send rf as 0]
func TestAlterDatabaseSendsTheRaiseAndTypesTheReply(t *testing.T) {
	var seen wire.RingAdminRequest
	refuse := false
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != wire.AdminAlterDatabase {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		seen = request
		if refuse {
			conn.refuse(frame, cluster.CodeRFUnsupported, "replication factor 2 needs at least 3 voters, and this cluster has 2. Nothing was changed.")
			return
		}
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 7, RF: *request.RF, WasRF: 1, CopiesReady: 8192, CopiesTotal: 16384})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.AlterDatabase(testContext(t), "app", 2)
	if err != nil {
		t.Fatal(err)
	}
	if seen.Database != "app" || seen.RF == nil || *seen.RF != 2 {
		t.Errorf("the server saw %+v", seen)
	}
	if want := (DatabaseAlter{ID: 7, RF: 2, WasRF: 1, CopiesReady: 8192, CopiesTotal: 16384}); got != want {
		t.Fatalf("AlterDatabase gave %+v, want %+v", got, want)
	}
	refuse = true
	_, err = client.AlterDatabase(testContext(t), "app", 2)
	var coded *Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeRFUnsupported {
		t.Fatalf("a refusal came back as %v, want the RF_UNSUPPORTED *Error", err)
	}
}

// TestDescribeDatabaseCarriesTheCopyProgress: copies_ready and copies_total reach the caller.
func TestDescribeDatabaseCarriesTheCopyProgress(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		adminReplyFrame(t, conn, frame, wire.RingAdminReply{Cmd: request.Cmd, Name: "app", DatabaseID: 7, RF: 2, Storage: wire.AdminStorageDisk,
			Buckets: []wire.RingAdminListed{}, CopiesReady: 812, CopiesTotal: 16384})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeDatabase(testContext(t), "app", PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got.CopiesReady != 812 || got.CopiesTotal != 16384 {
		t.Fatalf("DescribeDatabase gave %d of %d copies, want 812 of 16384", got.CopiesReady, got.CopiesTotal)
	}
}
