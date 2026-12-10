package wire

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// RU-3 acceptance test for the statement site of the feature gate; each case names the mutation it
// must catch. A statement that ships a clause writing vocabulary above the cluster version declares
// the feature, and the create refuses it until the cluster runs the version that carries it.

// ru3CreateFeature is the test-only create clause: this release has none, so the gate is exercised
// with a row a test supplies.
func ru3CreateFeature(level uint8) cluster.Feature {
	return cluster.Feature{Name: "declaring a bucket field of the next release", Level: level + 1}
}

// ru3CreateBucketFeatures installs features as the create statement's list and restores the empty
// list afterwards.
func ru3CreateBucketFeatures(t *testing.T, features []cluster.Feature) {
	t.Helper()
	before := createBucketFeatures
	createBucketFeatures = features
	t.Cleanup(func() { createBucketFeatures = before })
}

// TestACreateBucketStatementRefusesAFeatureTheClusterVersionDoesNotCarry pins the site: at the
// version this build bootstraps at, a create whose clause needs the next version is refused, the
// refusal is the feature sentence, it comes before the database is read (a database that does not
// exist answers the feature, not NOT_FOUND), and nothing is written, because the same create applies
// once the list is empty. At a cluster that has been bootstrapped at the next version the same
// clause applies. Against: no gate at the site (the bucket is created at this release's version),
// and a gate placed after the database lookup.
func TestACreateBucketStatementRefusesAFeatureTheClusterVersionDoesNotCarry(t *testing.T) {
	ctx := context.Background()
	node, _ := u30iFresh(t)
	level := node.raft.ClusterVersion()
	if level != cluster.StateLevel {
		t.Fatalf("the test node runs cluster version %d, want this build's %d", level, cluster.StateLevel)
	}
	feature := ru3CreateFeature(level)
	ru3CreateBucketFeatures(t, []cluster.Feature{feature})
	total := []Field{{Name: "Total", Type: "int"}}

	if _, err := node.CreateBucket(ctx, u30iDB, "Order", total...); err == nil {
		t.Fatalf("a create clause of version %d applied on a cluster at %d", feature.Level, level)
	} else {
		if want := fmt.Sprintf("%s needs cluster version %d", feature.Name, feature.Level); !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument {
			t.Errorf("the refusal %v is not a %s error", err, cluster.CodeInvalidArgument)
		}
	}

	if _, err := node.CreateBucket(ctx, "no-such-database", "Order", total...); err == nil || !strings.Contains(err.Error(), feature.Name) {
		t.Errorf("with a database that does not exist the create answered %v, want the feature refusal: the gate must come before the database is read", err)
	}

	ru3CreateBucketFeatures(t, nil)
	if _, err := node.CreateBucket(ctx, u30iDB, "Order", total...); err != nil {
		t.Fatalf("with no feature declared the create was refused: %v", err)
	}
	ru1Close(t, node)

	dir := filepath.Join(t.TempDir(), "ring")
	next := ru1MustOpen(t, dir, ru2Persona(), ru2PersonaRows())
	defer ru1Close(t, next)
	ru2AwaitVersion(t, next, level+1)
	if got := next.raft.ClusterVersion(); got != level+1 {
		t.Fatalf("the node bootstrapped at cluster version %d, want %d", got, level+1)
	}
	ru3CreateBucketFeatures(t, []cluster.Feature{feature})
	if _, err := next.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if _, err := next.CreateBucket(ctx, u30iDB, "Order", total...); err != nil {
		t.Fatalf("a create clause of version %d was refused on a cluster at %d: %v", feature.Level, level+1, err)
	}
}

// TestACreateBucketStatementReadsThePublishedVersion pins where the statement's version comes from:
// the one the node has published, not the one its state has applied. The node is opened on a
// directory written at this build's version, stands in for a finalize to the next version whose
// CLUSTER_VERSION marker write fails (RU-2's documented lag: the state moves, the published version
// stays), and a create clause of the next version must still be refused, because a published version
// at or behind the applied one refuses a moment longer and never admits early. Once an applied entry
// retries the marker and the version is published, the same clause applies. Against: a site that
// reads the state's ClusterVersion (it admits the clause while the node publishes the old version,
// which is the RU-2 window a snapshot restore or a failed marker opens).
func TestACreateBucketStatementReadsThePublishedVersion(t *testing.T) {
	ctx := context.Background()
	dir := ru1Written(t)
	var refuse atomic.Bool
	restore := cluster.SetClusterVersionMarkerHooksForTest(func(path string, contents []byte) error {
		if refuse.Load() {
			return errors.New("the marker write is refused for this test")
		}
		return storage.WriteFileDurably(path, contents)
	}, nil)
	node := ru1MustOpen(t, dir, ru1Range(7, 8, 7), map[uint8]int{8: 16})
	defer func() {
		ru1Close(t, node)
		restore()
	}()

	refuse.Store(true)
	ru1Finalize(t, node, 7, 8)
	refuse.Store(false)
	if applied := node.raft.State().ClusterVersion; applied != 8 {
		t.Fatalf("the state is at version %d after the finalize, want 8", applied)
	}
	if published := node.raft.ClusterVersion(); published != 7 {
		t.Fatalf("the node published version %d while its marker write failed, want the previous 7: the test needs the published version to lag the applied one", published)
	}

	feature := ru3CreateFeature(7)
	ru3CreateBucketFeatures(t, []cluster.Feature{feature})
	total := []Field{{Name: "Total", Type: "int"}}
	if _, err := node.CreateBucket(ctx, u30iDB, "Order", total...); err == nil {
		t.Fatalf("a create clause of version %d applied while the node published version 7: the site read the applied version", feature.Level)
	} else if !strings.Contains(err.Error(), feature.Name) {
		t.Errorf("the refusal %q does not name the feature %q", err, feature.Name)
	}

	if _, err := node.CreateDatabase(ctx, "later"); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	ru2AwaitVersion(t, node, 8)
	if _, err := node.CreateBucket(ctx, u30iDB, "Order", total...); err != nil {
		t.Fatalf("the same create clause was refused after version %d was published: %v", feature.Level, err)
	}
}

// TestThisReleaseNeedsNoCreateBucketFeature is the guard on the production list: v1.3's create
// writes only vocabulary the version it bootstraps at carries, so the list is empty and the gate is
// a no-op in production. Against: shipping a test-only row in the list the build uses.
func TestThisReleaseNeedsNoCreateBucketFeature(t *testing.T) {
	for _, feature := range createBucketFeatures {
		t.Errorf("the build's create-bucket statement declares %+v, which no clause of this release writes", feature)
	}
}
