package wire

import (
	"context"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAStoppingRefusalFollowsTheStepGuard: a node in a clean stop refuses a write before it applies anything
// and tags that refusal not_applied (Writer.stoppingRefusal). The tag is true of the step and says nothing
// of the command: at the first step of a create, an alter or a drop it stands, and after a committed step
// the command answers unknown. The STOPPING frame itself carries no write_outcome (only UNAVAILABLE does),
// so the run's error is read directly.
func TestAStoppingRefusalFollowsTheStepGuard(t *testing.T) {
	node, _ := u30iFresh(t)
	ctx := context.Background()
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	stopping := func() error {
		return notApplied(&cluster.Error{Code: cluster.CodeStopping, Message: "this node is stopping. Nothing was written"})
	}
	createBase, alterBase, dropBase := node.creator.cfg, node.alterer.cfg, node.dropper.cfg
	for at, want := range []string{WriteNotApplied, WriteUnknown} {
		t.Run(fmt.Sprintf("create at write %d", at), func(t *testing.T) {
			config := createBase
			config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: refusesAt(at, stopping())}
			_, runErr := NewCreateBucket(config).Run(ctx, dbID, fmt.Sprintf("StopCreate%d", at), []FieldEntry{{Name: "Name", Type: "string"}})
			requireErrorWord(t, runErr, want)
		})
		t.Run(fmt.Sprintf("alter at write %d", at), func(t *testing.T) {
			// An alter has one write before its bump, so a second write is the bump's proposal: the refusal is
			// injected at the bump instead.
			bucket := fmt.Sprintf("StopAlter%d", at)
			node.creator = NewCreateBucket(createBase)
			if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
				t.Fatal(err)
			}
			config := alterBase
			if at == 0 {
				config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: refusesAt(0, stopping())}
			} else {
				config.Bumper = &outcomeBumper{inner: config.Bumper, failFrom: 1, err: stopping()}
			}
			_, runErr := NewAlterBucket(config).Run(ctx, dbID, bucket, AlterChange{Add: []FieldEntry{{Name: "Extra", Type: "string"}}})
			requireErrorWord(t, runErr, want)
		})
		t.Run(fmt.Sprintf("drop at write %d", at), func(t *testing.T) {
			bucket := fmt.Sprintf("StopDrop%d", at)
			node.creator = NewCreateBucket(createBase)
			if _, err := node.CreateBucket(ctx, u30iDB, bucket, Field{Name: "Name", Type: "string"}); err != nil {
				t.Fatal(err)
			}
			config := dropBase
			config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: refusesAt(at, stopping())}
			runErr := NewDropBucket(config).Run(ctx, dbID, bucket)
			requireErrorWord(t, runErr, want)
		})
	}
}

func requireErrorWord(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatal("the run succeeded although its write was refused")
	}
	if word, found := outcomeOf(err); !found || word != want {
		t.Fatalf("the run answered %v (word %q, tagged %v), want %q", err, word, found, want)
	}
}
