package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// transientRefuser refuses the first n writes of a create with code and runs the rest for real.
type transientRefuser struct {
	inner   Sender
	code    cluster.Code
	refuse  int
	attempt int
}

func (s *transientRefuser) Write(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	s.attempt++
	if s.attempt <= s.refuse {
		return WriteAnswer{}, &cluster.Error{Code: s.code, Message: "refused for the test"}
	}
	return s.inner.Write(ctx, req)
}

// TestCreateBucketRetriesATransientNoQuorum is BUG-0871: one NO_QUORUM or LEASE_LAPSED refusal of
// a create step ends the create with that refusal, though the create is safe to repeat and the
// refusal clears with the next lease round. The node now repeats it inside a bound.
func TestCreateBucketRetriesATransientNoQuorum(t *testing.T) {
	for _, code := range []cluster.Code{cluster.CodeNoQuorum, cluster.CodeLeaseLapsed} {
		t.Run(code.String(), func(t *testing.T) {
			node, _ := u30iFresh(t)
			config := node.creator.cfg
			config.Sender = &transientRefuser{inner: nodeSender{node: node}, code: code, refuse: 1}
			node.creator = NewCreateBucket(config)
			if _, err := node.CreateBucket(context.Background(), u30iDB, "Retried", Field{Name: "Name", Type: "string"}); err != nil {
				t.Fatalf("a create that meets one %s refusal must succeed from the caller's side: %v", code, err)
			}
			if _, err := node.CreateBucket(context.Background(), u30iDB, "Retried", Field{Name: "Name", Type: "string"}); err != nil {
				t.Fatalf("the bucket must exist once, declared: a repeat answers it: %v", err)
			}
		})
	}
}

// TestCreateBucketGivesUpOnAPersistentNoQuorum shows the retry is bounded and that the refusal
// the caller then sees keeps its code and names the command to repeat.
func TestCreateBucketGivesUpOnAPersistentNoQuorum(t *testing.T) {
	node, _ := u30iFresh(t)
	config := node.creator.cfg
	refuser := &transientRefuser{inner: nodeSender{node: node}, code: cluster.CodeNoQuorum, refuse: 1 << 30}
	config.Sender = refuser
	node.creator = NewCreateBucket(config)
	defer func(old time.Duration) { ddlTransientBudget = old }(ddlTransientBudget)
	ddlTransientBudget = 300 * time.Millisecond

	start := time.Now()
	_, err := node.CreateBucket(context.Background(), u30iDB, "Never", Field{Name: "Name", Type: "string"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum {
		t.Fatalf("a persistent refusal must come back as NO_QUORUM, got %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("the retry is bounded by %s but ran %s", ddlTransientBudget, took)
	}
	if refuser.attempt < 2 {
		t.Fatalf("the create was tried %d time(s); a bounded retry tries again", refuser.attempt)
	}
	if text := err.Error(); !strings.Contains(text, "create bucket Never in "+u30iDB) || !strings.Contains(text, "safe to repeat") {
		t.Fatalf("the refusal after the bound must name the command to repeat: %s", text)
	}
}

// TestCreateBucketRetryStopsWhenTheCallerCancels shows a cancelled caller context ends the
// bounded retry at once and the refusal keeps its code (verifier addition for BUG-0871).
func TestCreateBucketRetryStopsWhenTheCallerCancels(t *testing.T) {
	node, _ := u30iFresh(t)
	config := node.creator.cfg
	refuser := &transientRefuser{inner: nodeSender{node: node}, code: cluster.CodeNoQuorum, refuse: 1 << 30}
	config.Sender = refuser
	node.creator = NewCreateBucket(config)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := node.CreateBucket(ctx, u30iDB, "Cancelled", Field{Name: "Name", Type: "string"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum {
		t.Fatalf("a cancelled retry must still return NO_QUORUM, got %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the caller cancelled after 150ms but the retry ran %s of its %s budget", took, ddlTransientBudget)
	}
}
