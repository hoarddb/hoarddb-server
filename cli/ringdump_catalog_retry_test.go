package cli

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"

	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestADumpsCatalogReadsWaitOutANoQuorumAndALeaseLapse: the dump reads the catalog through
// ringDumpSource, and one brief NO_QUORUM or LEASE_LAPSED on a read stopped the whole dump
// with exit 8 and no file (BUG-0963). Each read is now sent again and answered.
// [BREAK: send the admin reads once in ringclient]
func TestADumpsCatalogReadsWaitOutANoQuorumAndALeaseLapse(t *testing.T) {
	for _, code := range []ringwire.Code{ringwire.CodeNoQuorum, ringwire.CodeLeaseLapsed} {
		t.Run(code.String(), func(t *testing.T) {
			stub, client := startAdminStubDriver(t, func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, ringwire.Code, string) {
				if n <= 2 {
					return wire.RingAdminReply{}, code, "the lease round ran late; retry in a moment"
				}
				return wire.RingAdminReply{Databases: []wire.RingAdminDatabase{{Name: "app", DatabaseID: 5, RF: 1}}}, 0, ""
			})
			var source ringDumpSource = ringClientSource{client: client}
			page, err := source.ShowDatabases(context.Background(), ring.PageRequest{})
			if err != nil {
				t.Fatalf("a catalog read refused twice and then answered stopped the dump: %v", err)
			}
			if len(page.Databases) != 1 || page.Databases[0].Name != "app" {
				t.Fatalf("the page is %+v, want database app", page.Databases)
			}
			if got := stub.sent(); len(got) != 3 {
				t.Fatalf("sent %v, want the read and two resends", got)
			}
		})
	}
}
