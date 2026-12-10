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

// ringDriverDial is ringUsersDial on the hoarddb-go driver, failing the test unless the login
// works within timeout. The dump's tests use it; the join and route tests keep the older client.
func ringDriverDial(t *testing.T, addr, user, password string, timeout time.Duration) *ring.Client {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, err := ring.Dial(ctx, ring.Options{Addr: addr, Login: ring.NewLogin(user, password), Insecure: true})
		cancel()
		if err == nil {
			t.Cleanup(func() { _ = client.Close() })
			return client
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s could not log in on %s within %v: %v", user, addr, timeout, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// roundTripDriverClients dials every member of a test cluster as root over the driver, for the
// tests whose oracle is the dumped file rather than internal/dumpcheck.
func roundTripDriverClients(t *testing.T, nodes []*ringJoinNode) []*ring.Client {
	t.Helper()
	clients := make([]*ring.Client, len(nodes))
	for index, node := range nodes {
		clients[index] = ringDriverDial(t, node.driver, "root", dumpClusterPassword, 30*time.Second)
	}
	return clients
}
