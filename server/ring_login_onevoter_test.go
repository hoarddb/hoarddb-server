package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestALoginAsksOneReadIndexNotOnePerRequest: a cluster login asks for the users' read index once,
// never per request, on a one-member cluster and on a three-member one. Break: ask per request; red
// (the count is not one).
func TestALoginAsksOneReadIndexNotOnePerRequest(t *testing.T) {
	oneVoter := func(t *testing.T) (string, *ringclient.Login) {
		_, addr := newTCPEnabledServer(t, nil)
		return addr, ringclient.NewLogin("admin", testRootPassword)
	}
	member := func(t *testing.T) (string, *ringclient.Login) {
		tr := newTrio(t, []string{"node-a"}, nil)
		tr.start(rootTestPassword, "node-a")
		return tr.nodes["node-a"].driver, ringclient.NewLogin("root", rootTestPassword)
	}
	for _, test := range []struct {
		name  string
		start func(t *testing.T) (string, *ringclient.Login)
		want  int64
	}{
		{name: "one-member cluster", start: oneVoter, want: 1},
		{name: "three-member cluster", start: member, want: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr, login := test.start(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			dial := func() (*ringclient.Client, error) {
				return ringclient.Dial(ctx, ringclient.Options{Addr: addr, Login: login, Insecure: true})
			}
			// The first login may meet a node still opening; it is not the one counted.
			for {
				first, err := dial()
				if err == nil {
					_ = first.Close()
					break
				}
				if ctx.Err() != nil {
					t.Fatalf("no login on the %s: %v", test.name, err)
				}
				time.Sleep(100 * time.Millisecond)
			}
			var asked atomic.Int64
			loginReadIndexHook = func() { asked.Add(1) }
			t.Cleanup(func() { loginReadIndexHook = nil })
			client, err := dial()
			if err != nil {
				t.Fatalf("a login on the %s: %v", test.name, err)
			}
			defer func() { _ = client.Close() }()
			for range 3 {
				if _, err := client.ShowDatabases(ctx, ringclient.PageRequest{}); err != nil {
					t.Fatalf("a request after the login: %v", err)
				}
			}
			if got := asked.Load(); got != test.want {
				t.Fatalf("a login and three requests on the %s asked for %d read indexes, want %d", test.name, got, test.want)
			}
		})
	}
}
