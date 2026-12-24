package cli

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringAPIAt returns the session's RingAPI on a live server the way runRingSession builds it: one
// driver client for every statement, the user statements included. The server must accept an
// insecure login of user. The client closes with the test.
func ringAPIAt(t testing.TB, addr, user, password string) RingAPI {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	client, err := ring.Dial(ctx, ring.Options{Addr: addr, User: user, Password: password, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return NewRingAPIWithWaiting(client, newRingWaitingDial(addr, user, password, "", nil, true))
}
