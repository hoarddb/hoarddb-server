package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestHealthCheckCountsTheEarlierStoreBuckets: the dump asks every member's health check
// how many buckets its earlier single-node store holds (ringclient.EarlierStoreBuckets) and
// refuses when it is not zero. The count must be that store's and no other: zero on a node
// that holds only ring buckets, and one more for each bucket seeded in the earlier store. The
// earlier store is seeded in process through the engine; a ring node refuses the opcodes that
// would do it over the wire (BUG-0950).
func TestHealthCheckCountsTheEarlierStoreBuckets(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := ringclient.Dial(ctx, ringclient.Options{Addr: addr, User: "admin", Password: "test123", Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	earlierStoreBuckets := func() int64 {
		t.Helper()
		count, err := client.EarlierStoreBuckets(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return count
	}

	if got := earlierStoreBuckets(); got != 0 {
		t.Fatalf("a node with nothing in its earlier store reports %d buckets", got)
	}
	client2 := dialTCPServer(t, addr)
	client2.login()
	ringAdmin(t, client2, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "app"})
	ringAdmin(t, client2, wire.RingAdminRequest{Cmd: wire.AdminCreateBucket, Database: "app", Name: "User",
		Fields: []wire.RingAdminField{{Name: "Name", Type: "string"}}})
	if got := earlierStoreBuckets(); got != 0 {
		t.Fatalf("a ring bucket was counted in the earlier store: %d", got)
	}

	if _, err := qs.core.CreateDatabase("legacyapp"); err != nil {
		t.Fatal(err)
	}
	for position, name := range []string{"Users", "Orders"} {
		if _, err := qs.core.CreateBucket(CreateBucketRequest{Database: "legacyapp", Name: name, Type: BucketTypeHash}); err != nil {
			t.Fatal(err)
		}
		if got := earlierStoreBuckets(); got != int64(position+1) {
			t.Fatalf("after %d earlier-store buckets the health check reports %d", position+1, got)
		}
	}
}
