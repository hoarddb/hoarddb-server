package cli

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The ringclient form of the single-node host. It is removed once its callers move to the
// driver (the file list is in ringclient_imports_test.go:ringclientOptionalImporters); the single-node
// tests that use the driver call newRingDriverHost.

// newRingTestHost starts the real server in process on a loopback port and returns the
// address it listens on and a client logged in as root. The port is reserved by listening on
// port 0 and closing, because the service does not report the port it bound.
func newRingTestHost(t *testing.T) (addr string, client *ringclient.Client) {
	t.Helper()
	return newRingTestHostOn(t, reserveLoopbackPort)
}

// newRingTestHostOn is newRingTestHost with the port reservation passed in, so a test can make
// the reserved port be taken before the service binds it.
func newRingTestHostOn(t *testing.T, reserve func() (string, error)) (addr string, client *ringclient.Client) {
	t.Helper()
	addr, service := startRingTestService(t, reserve)
	t.Cleanup(func() { _ = service.Stop() })
	var err error
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	client, err = ringclient.Dial(ctx, ringclient.Options{Addr: addr, Login: ringclient.NewLogin("root", "live-test-password"), Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return addr, client
}
