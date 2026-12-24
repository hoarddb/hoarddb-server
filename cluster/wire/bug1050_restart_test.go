package wire_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestARestartedOwnerHoldingABumpApplyRefusesTheAlterAndDoesNotVouch (BUG-1050): the owner of a
// declaration restarted and its apply of the committed bump is held, so its state is not loaded and it has
// published less than the cluster has. While the apply is held the alter is refused, and a member that is
// level with the cluster reads the declaration from it and is refused too, caching nothing: the owner
// cannot vouch for a version it has not published. After the apply is released both succeed.
func TestARestartedOwnerHoldingABumpApplyRefusesTheAlterAndDoesNotVouch(t *testing.T) {
	if raceDetector {
		// The rig's first restart of the owner (before any hold is armed) needs n2 committed active within
		// 60 s; under -race on four CPUs it took 66 s once and gave up twice in three runs, with no leader known.
		// The same rig passes in BUG-1180's restart test only by that margin. Not a vouch fault: nothing of
		// the vouched read runs before the gate arms. The non-race build runs it.
		t.Skip("the restarted owner cannot rejoin within the rig's 60 s under -race on four CPUs")
	}
	rig := restartOwnerBelowFirstAlter(t)
	ctx := context.Background()

	requireStateRefusal(t, retryUntilNotTransient(t, func(try context.Context) error {
		rig.requireHeldNotLeading(t)
		return rig.addField(try, rig.c.Node(rig.coordinator), "Phone")
	}), rig.coordinator)

	if err := rig.leader.ForgetDeclarationsForTest(bug1180DB); err != nil {
		t.Fatalf("emptying the member's declaration cache: %v", err)
	}
	owner := rig.c.Node(rig.owner)
	rig.requireDeclarationHolder(t)
	err := sendPastDeadConnection(t, func(try context.Context) error {
		rig.requireHeldNotLeading(t)
		_, insertErr := rig.leader.Insert(try, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "k1"}, {Key: "name", Value: "a"}})
		return insertErr
	})
	// The code alone proves nothing: an owner that did not answer is DECL_UNAVAILABLE too, with or without
	// the vouch. Only the owner-behind wording says the owner answered and was found behind.
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable || !strings.Contains(refusal.Message, "has applied schema version") {
		rig.requireDeclarationHolder(t)
		t.Fatalf("a member at schema_version %d read bucket %s from the restarted owner %s, which has published less, and got %v, want DECL_UNAVAILABLE saying the owner is behind (owner now: StateLoaded=%v, schema_version %d, state_seq %d; member: state_seq %d, %d cached declarations)",
			rig.committed, rig.bucket, rig.owner, err, owner.StateLoaded(), owner.State().Databases[0].SchemaVersion, owner.State().StateSeq, rig.leader.State().StateSeq, rig.leader.DeclCacheEntriesForTest())
	}
	if cached := rig.leader.DeclCacheEntriesForTest(); cached != 0 {
		t.Fatalf("the member cached %d declarations from an owner that could not vouch for its version, want none", cached)
	}

	rig.gate.let()
	rig.releaseCoordinator()
	rig.c.Await(rig.owner+" to load its state", bug1180Bound, func() bool { return rig.c.Node(rig.owner).StateLoaded() })
	bug1180Retry(t, rig.c, "the alter after the apply was released", func() error {
		return rig.addField(ctx, rig.c.Node(rig.coordinator), "Phone")
	})
	bug1180Retry(t, rig.c, "an insert at the member after the apply was released", func() error {
		_, insertErr := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "k2"}, {Key: "Phone", Value: "1"}})
		return insertErr
	})
}

// bug1050DeadConnectionBound bounds the resends past the member's connections to the killed owner.
const bug1050DeadConnectionBound = 10 * time.Second

// deadConnectionRefusal says the read never reached the restarted owner: the member used a pooled
// connection to the process that was killed. That failure drops the connection, so a resend dials anew.
func deadConnectionRefusal(err error) bool {
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable {
		return false
	}
	for _, cause := range []string{"use of closed network connection", "broken pipe", "connection reset by peer", ": EOF"} {
		if strings.Contains(refusal.Message, cause) {
			return true
		}
	}
	return false
}

// sendPastDeadConnection is retryUntilNotTransient that also sends again, for at most
// bug1050DeadConnectionBound, while the answer is a deadConnectionRefusal.
func sendPastDeadConnection(t *testing.T, send func(context.Context) error) error {
	t.Helper()
	deadline := time.Now().Add(bug1050DeadConnectionBound)
	for {
		err := retryUntilNotTransient(t, send)
		if !deadConnectionRefusal(err) || time.Now().After(deadline) {
			return err
		}
		<-time.After(100 * time.Millisecond)
	}
}

// transientRefusal says the node refused for a reason a driver sends the request again for. It classifies by
// code first: DECL_UNAVAILABLE is never retried whatever its cause text says (a silent holder carries
// "context deadline exceeded", pinned by decl_text_test.go), and neither is the UNAVAILABLE state refusal
// this test asserts. Only NO_QUORUM, LEASE_LAPSED and the alter's own "safe to repeat" wordings are.
func transientRefusal(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, wire.ErrDeclUnavailable) {
		return false
	}
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		switch refusal.Code {
		case cluster.CodeDeclUnavailable:
			return false
		case cluster.CodeNoQuorum, cluster.CodeLeaseLapsed:
			return true
		}
	}
	message := err.Error()
	if strings.Contains(message, "wrote nothing") {
		return false
	}
	// The alter's bump timeout is not always a *cluster.Error (the wait's own context error closes the text),
	// so its wording is matched exactly: the refusal says it is safe to repeat.
	return strings.Contains(message, "cannot see a majority") ||
		(strings.Contains(message, "safe to repeat") && (strings.Contains(message, "committing the schema bump") || strings.Contains(message, "has an unknown outcome")))
}

// bug1050MajorityBound bounds a streak of no-majority answers while the applies are held. A cluster that
// sees no majority for longer than this cannot be probed at all, and a run that waited it out passed
// after 34 to 54 s of outage without testing anything in that time.
const bug1050MajorityBound = 5 * time.Second

// noMajority says the refusal is the node's lack of a voter majority.
func noMajority(err error) bool {
	var refusal *cluster.Error
	if errors.As(err, &refusal) && (refusal.Code == cluster.CodeNoQuorum || refusal.Code == cluster.CodeLeaseLapsed) {
		return true
	}
	return strings.Contains(err.Error(), "cannot see a majority")
}

// retryUntilNotTransient sends again, each try with its own 10 s context, for at most 60 s in all, while
// the answer is a transientRefusal, and fails the test when the answers are no-majority ones for longer than
// bug1050MajorityBound. Each retried answer is logged with its time so a run shows what was retried.
func retryUntilNotTransient(t *testing.T, send func(context.Context) error) error {
	t.Helper()
	var err error
	start := time.Now()
	var outageSince time.Time
	for deadline := start.Add(60 * time.Second); time.Now().Before(deadline); {
		attempt, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = send(attempt)
		cancel()
		if !transientRefusal(err) {
			t.Logf("answer after %s: %v", time.Since(start).Round(time.Millisecond), err)
			return err
		}
		t.Logf("retrying at %s: %v", time.Since(start).Round(time.Millisecond), err)
		switch {
		case !noMajority(err):
			outageSince = time.Time{}
		case outageSince.IsZero():
			outageSince = time.Now()
		case time.Since(outageSince) > bug1050MajorityBound:
			t.Fatalf("the cluster has seen no majority for %s while the applies are held: %v", time.Since(outageSince).Round(time.Millisecond), err)
		}
		<-time.After(100 * time.Millisecond)
	}
	return err
}
