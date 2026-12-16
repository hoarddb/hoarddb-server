package control

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// TestForgetDropsTheClientAndANoticeDoesNotDialAMemberWithNoAddress: [a removed member is out of
// the member list and has no address, so a notice sends nothing to it and creates no client, and
// Forget closes the client held from before the removal]. BREAK: leave a removed member in the
// list, or keep its client after Forget.
func TestForgetDropsTheClientAndANoticeDoesNotDialAMemberWithNoAddress(t *testing.T) {
	var dials atomic.Int32
	members := []string{"a", "b", "c"}
	addrs := map[string]string{"b": "127.0.0.1:1", "c": "127.0.0.1:2"}
	control, err := New(Config{
		SelfID: "a", StepDown: time.Second,
		TermBarrierApplied: func() bool { return true },
		Lowering:           func() (int64, int64) { return 0, 0 },
		Members:            func() []string { return members },
		Addr:               func(id string) (string, bool) { addr, ok := addrs[id]; return addr, ok },
		Dial: func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, net.ErrClosed
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = control.Close() })
	if _, err := control.client("c"); err != nil {
		t.Fatal(err)
	}
	if !control.Held("c") {
		t.Fatal("no client is held for c before the removal")
	}
	members = []string{"a", "b"}
	delete(addrs, "c")
	if err := control.Forget("c"); err != nil {
		t.Fatal(err)
	}
	control.Notice(1, 2)
	control.notice.Wait()
	if control.Held("c") {
		t.Fatal("a client is held for the removed c")
	}
	if _, err := control.client("c"); err == nil || control.Held("c") {
		t.Fatalf("client(c) gave %v and left a client: a removed member has no address", err)
	}
}
