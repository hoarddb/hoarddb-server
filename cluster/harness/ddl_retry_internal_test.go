package harness

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestRetryDDLSendsAgainAfterAStaleEpochRefusal: a member right after its restart can be one membership
// round behind the cluster, and refuses the statement with STALE_EPOCH. The wire contract
// (clients/handbook/wire.md, the retry column of STALE_EPOCH) has a client refresh and send the
// statement again, so a DDL step that models a client sends it again too, and an acknowledged second
// attempt is no finding. [BREAK: retryDDL gives up on any refusal that is not UNAVAILABLE, LEASE_LAPSED or NO_QUORUM]
func TestRetryDDLSendsAgainAfterAStaleEpochRefusal(t *testing.T) {
	restarted := &member{id: "n3", node: &wire.Node{}}
	r := &runner{
		t:     t,
		c:     &Cluster{ids: []string{"n3"}, members: map[string]*member{"n3": restarted}},
		l:     NewLedger(t, LedgerOptions{}),
		s:     Schedule{Seed: 68138101},
		start: time.Now(),
	}
	attempts := 0
	acknowledged := r.retryDDL("n3", "alter bucket sched0 add field extra", func(context.Context, *wire.Node) error {
		attempts++
		if attempts == 1 {
			return &cluster.Error{Code: cluster.CodeStaleEpoch, Message: "slot 348 of 1 is owned by n3 at epoch 4 and this request carried epoch 5"}
		}
		return nil
	})
	if !acknowledged || attempts != 2 {
		t.Fatalf("retryDDL acknowledged=%v after %d attempts, want true after 2: a STALE_EPOCH refusal is sent again, as a client does", acknowledged, attempts)
	}
}

// TestRetryDDLSendsAgainAfterADeclUnavailableRefusal: BUG-1055. A member that restarted is committed
// down until the leader activates it again, and a create through it whose declaration slot it owns
// alone (replication factor 1) is refused DECL_UNAVAILABLE until then. The wire contract
// (clients/handbook/wire.md, the retry column of DECL_UNAVAILABLE: "yes, in a few seconds") has a
// client send the statement again, so the DDL step does too: giving up on the first answer reported
// "not acknowledged within 30s" for a refusal that was never given the 30 s.
// [BREAK: retryDDL gives up on DECL_UNAVAILABLE]
func TestRetryDDLSendsAgainAfterADeclUnavailableRefusal(t *testing.T) {
	restarted := &member{id: "n2", node: &wire.Node{}}
	r := &runner{
		t:     t,
		c:     &Cluster{ids: []string{"n2"}, members: map[string]*member{"n2": restarted}},
		l:     NewLedger(t, LedgerOptions{}),
		s:     Schedule{Seed: 237735285},
		start: time.Now(),
	}
	attempts := 0
	acknowledged := r.retryDDL("n2", "create bucket sched0", func(context.Context, *wire.Node) error {
		attempts++
		if attempts == 1 {
			return &cluster.Error{Code: cluster.CodeDeclUnavailable, Message: `declaration unavailable: slot 348 of database "app" belongs to this node (n2), which the cluster still lists as down`}
		}
		return nil
	})
	if !acknowledged || attempts != 2 {
		t.Fatalf("retryDDL acknowledged=%v after %d attempts, want true after 2: a DECL_UNAVAILABLE refusal is sent again, as a client does", acknowledged, attempts)
	}
}
