package server

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestALoginCutOffFromTheMajorityIsRefusedWithoutASalt (§17 item 1): with the two other members
// down, a login at the one left is refused with the no-quorum text and no challenge: the node
// computes no salt for the name. Break: answer with a salt when no majority answers; red (the
// login succeeds from the table the node applied).
func TestALoginCutOffFromTheMajorityIsRefusedWithoutASalt(t *testing.T) {
	tr, root := threeMembers(t, 0)
	tr.installedEverywhere(createUser(t, root, "ada", "ada-password-12", nil), threeNodeIDs...)
	tr.stop("node-b", "node-c")
	var challenged atomic.Int64
	unknownUserSaltHook = func() { challenged.Add(1) }
	t.Cleanup(func() { unknownUserSaltHook = nil })

	began := time.Now()
	err := tr.scramLogin("node-a", "ada", "ada-password-12")
	if err == nil {
		t.Fatal("a login on a member cut off from the majority succeeded")
	}
	if !strings.Contains(err.Error(), "cannot see a majority of the cluster's 3 voters") || !strings.Contains(err.Error(), "so it refuses reads and writes") {
		t.Fatalf("a login cut off from the majority answered %q, want the no-quorum text", err)
	}
	if n := challenged.Load(); n != 0 {
		t.Fatalf("the cut-off node computed %d challenge salts, want none: it must refuse before it challenges", n)
	}
	if took := time.Since(began); took > 15*time.Second {
		t.Fatalf("the refusal took %v", took)
	}
}
