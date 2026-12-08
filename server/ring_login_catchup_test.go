package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// A first login at a lagging member (the binding of a login to a current user table): before a
// node answers a client-first it confirms its user table is current, with a read-index round with
// the leader and a wait until it has installed that state; a node that cannot reach a majority
// refuses the login as it refuses reads and writes, and hands out no salt.

// userApplyDelay is how long the delayed member's FSM holds each user command once armed: long
// enough that a login sent at once reaches it before the apply, well inside the login's bound.
const userApplyDelay = 1500 * time.Millisecond

// delayUserApplies makes the member named by the returned pointer, once set, apply each
// USER_CREATE and USER_ALTER userApplyDelay late, and returns the count of applies it delayed. It
// must run before the members open: a node keeps the gate it opened with.
func delayUserApplies(t *testing.T) (*atomic.Pointer[string], *atomic.Int64) {
	t.Helper()
	var target atomic.Pointer[string]
	var delayed atomic.Int64
	wire.HoldAppliesForTest(func(id string, kind byte) {
		if name := target.Load(); name != nil && *name == id && (kind == cluster.CommandUserCreate || kind == cluster.CommandUserAlter) {
			delayed.Add(1)
			time.Sleep(userApplyDelay)
		}
	})
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	return &target, &delayed
}

// scramLogin is one login through the exchange at id, with a fresh ringclient.Login.
func (tr *trio) scramLogin(id, user, password string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := ringclient.Dial(ctx, ringclient.Options{Addr: tr.nodes[id].driver, Login: ringclient.NewLogin(user, password), Insecure: true})
	if err != nil {
		return err
	}
	return client.Close()
}

// TestAFirstLoginAtALaggingFollowerSeesTheLeadersChange (§17 item 1, the ruling's acceptance
// test): a user created on the leader, and separately a password change there, followed at once
// by a first login through a follower whose apply of user commands is delayed, logs in. Break:
// skip the read-index round, or the wait for the install; red (the follower challenges with the
// salt it holds, the client derives the wrong keys and the proof is refused as CREDENTIALS).
func TestAFirstLoginAtALaggingFollowerSeesTheLeadersChange(t *testing.T) {
	delayed, delays := delayUserApplies(t)
	tr, _ := threeMembers(t, 0)
	leader := tr.leader(30 * time.Second)
	follower := "node-b"
	if leader == follower {
		follower = "node-c"
	}
	root := tr.login(leader, "root", rootTestPassword, 30*time.Second)

	t.Run("a create", func(t *testing.T) {
		delayed.Store(&follower)
		defer delayed.Store(nil)
		createUser(t, root, "ada", "ada-password-12", nil)
		if err := tr.scramLogin(follower, "ada", "ada-password-12"); err != nil {
			t.Fatalf("a first login at %s right after the create on the leader %s: %v", follower, leader, err)
		}
	})
	t.Run("a password change", func(t *testing.T) {
		tr.installedEverywhere(tr.qs(leader).ringNode.Users().StateSeq, threeNodeIDs...)
		delayed.Store(&follower)
		defer delayed.Store(nil)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		password := "ada-password-34"
		if _, err := root.AlterUser(ctx, "ada", ring.UserChange{Password: &password}); err != nil {
			t.Fatal(err)
		}
		if err := tr.scramLogin(follower, "ada", password); err != nil {
			t.Fatalf("a first login at %s with the new password right after the change on the leader %s: %v", follower, leader, err)
		}
	})
	if got := delays.Load(); got != 2 {
		t.Fatalf("%s delayed %d user commands, want the create and the change: the test did not reach a lagging follower", follower, got)
	}
}
