package cli

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
)

// newRingDriverHost is newRingTestHost on the hoarddb-go driver: the same in-process
// service, dialled with ring.Dial. The ringclient form stays for the tests that have not
// moved to the driver yet.
func newRingDriverHost(t *testing.T) (addr string, client *ring.Client) {
	t.Helper()
	return newRingDriverHostOn(t, reserveLoopbackPort)
}

// newRingDriverHostOn is newRingDriverHost with the port reservation passed in, the way
// newRingTestHostOn takes it.
func newRingDriverHostOn(t *testing.T, reserve func() (string, error)) (addr string, client *ring.Client) {
	t.Helper()
	addr, service := startRingTestService(t, reserve)
	t.Cleanup(func() { _ = service.Stop() })
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	client, err := ring.Dial(ctx, ring.Options{Addr: addr, User: "root", Password: "live-test-password", Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return addr, client
}
