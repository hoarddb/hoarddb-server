package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestAOneVoterNodeLogsInWithoutAReadIndex: a one-voter node holds the
// only user table there is, so its logins ask for no read index; a cluster member asks once per
// login, never per request. Break: ask on a one-voter node too; red (the count is not zero). Break:
// ask per request; red (the member's count is not one).
func TestAOneVoterNodeLogsInWithoutAReadIndex(t *testing.T) {
	oneVoter := func(t *testing.T) (string, *ringclient.Login) {
		_, addr := newTCPEnabledServer(t, nil)
		return addr, ringclient.NewLogin("admin", "test123")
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
		{name: "one-voter node", start: oneVoter, want: 0},
		{name: "cluster member", start: member, want: 1},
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
