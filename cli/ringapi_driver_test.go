package cli

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// ringAPIAt returns the session's RingAPI on a live server the way runRingSession builds it: the
// driver for the statements and a lazily dialled ringclient link for the user statements. The
// server must accept an insecure login of user. Both connections close with the test.
func ringAPIAt(t testing.TB, addr, user, password string) RingAPI {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	client, err := ring.Dial(ctx, ring.Options{Addr: addr, User: user, Password: password, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	users := newRingUsersLink(func(ctx context.Context) (ringUsersClient, error) {
		return ringclient.Dial(ctx, ringclient.Options{Addr: addr, User: user, Password: password, Insecure: true})
	})
	t.Cleanup(func() { _ = users.Close() })
	return NewRingAPI(client, users)
}
