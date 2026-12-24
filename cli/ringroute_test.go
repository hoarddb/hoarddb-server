package cli

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringRouteUntrustedLine is the stderr line printed for a member whose key is not pinned.
const ringRouteUntrustedLine = "is not pinned, so its documents are reached through"

// ringRouteCluster starts the join fixture, makes node-a, node-b and node-c active members and
// returns them with a database whose bucket Item has 64 documents, written through node-a.
func ringRouteCluster(t *testing.T, ctx context.Context, ids []string) []*ringJoinNode {
	t.Helper()
	nodes := ringJoinClusterWith(t, ringJoinOptions{pickListen: ringJoinPorts, advertise: true})
	members := []*ringJoinNode{nodes[0], nodes[1], nodes[3]}
	root := ringAPIAt(t, nodes[0].driver, "root", "live-test-password")
	for _, node := range members[1:] {
		if _, err := root.Join(ctx, node.id, node.listen, node.fingerprint, false); err != nil {
			t.Fatalf("join %s: %v", node.id, err)
		}
	}
	for _, node := range members[1:] {
		// A joined node logs a user in only after it has fetched the cluster's password key.
		ringUsersDial(t, node.driver, "root", "live-test-password", 30*time.Second)
	}
	entry, err := ring.Dial(ctx, ring.Options{Addr: nodes[0].driver, User: "root", Password: "live-test-password", Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = entry.Close() }()
	var view *ring.Topology
	for {
		view, err = entry.Topology(ctx, nil)
		if err == nil && len(view.Members) == len(members) {
			active := 0
			for _, member := range view.Members {
				if member.State == "active" && member.Addr != "" {
					active++
				}
			}
			if active == len(members) {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the three members never became active: %v, last view %+v", err, view)
		case <-time.After(200 * time.Millisecond):
		}
	}
	if _, err := entry.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := entry.CreateBucket(ctx, "app", "Item", []ring.FieldDecl{{Name: "N", Type: "int"}}); err != nil {
		t.Fatal(err)
	}
	bucket := entry.Bucket("app", "Item")
	for number, id := range ids {
		if _, err := bucket.Insert(ctx, id, ring.Doc{"N": number}); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	return members
}

// ringRouteRead dials the entry node the way the session does and reads every id back.
func ringRouteRead(t *testing.T, ctx context.Context, entry *ringJoinNode, pins []string, insecure bool, ids []string) string {
	t.Helper()
	var stderr, notice bytes.Buffer
	flags := &globalFlags{insecure: insecure, fingerprints: fingerprintFlag(pins)}
	client, _, _, exit := dialDriverSession(ctx, &stderr, &notice, flags,
		[]CLIOption{WithAddress(entry.driver), WithCredentials("root", "live-test-password")})
	if client == nil || exit != ExitOK {
		t.Fatalf("dial with pins %v: exit %d: %q", pins, exit, stderr.String())
	}
	defer func() { _ = client.Close() }()
	bucket := client.Bucket("app", "Item")
	for _, id := range ids {
		if _, err := bucket.Get(ctx, id); err != nil {
			t.Fatalf("pins %v, insecure %v: read of %s: %v", pins, insecure, id, err)
		}
	}
	return stderr.String()
}

// TestAKeyedStatementReachesEveryOwner: a keyed call goes to the member that owns the document.
// With -insecure every member is trusted. With one pin only the entry node is, and every other
// member's documents come through it, with one line telling the user what to pass to reach the
// member directly. One pin per member prints no line.
func TestAKeyedStatementReachesEveryOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ids := make([]string, 64)
	for number := range ids {
		ids[number] = fmt.Sprintf("route-%02d", number)
	}
	members := ringRouteCluster(t, ctx, ids)

	t.Run("insecure", func(t *testing.T) {
		if stderr := ringRouteRead(t, ctx, members[0], nil, true, ids); strings.Contains(stderr, ringRouteUntrustedLine) {
			t.Errorf("-insecure printed the untrusted-member line: %q", stderr)
		}
	})
	t.Run("one pin", func(t *testing.T) {
		stderr := ringRouteRead(t, ctx, members[0], []string{members[0].fingerprint}, false, ids)
		if count := strings.Count(stderr, ringRouteUntrustedLine); count != 1 {
			t.Fatalf("the untrusted-member line was printed %d times, want 1: %q", count, stderr)
		}
		if !strings.Contains(stderr, "-fingerprint") || !strings.Contains(stderr, "through "+members[0].driver) {
			t.Errorf("the line does not name -fingerprint and the entry node %s: %q", members[0].driver, stderr)
		}
	})
	t.Run("one pin per member", func(t *testing.T) {
		pins := []string{members[0].fingerprint, members[1].fingerprint, members[2].fingerprint}
		if stderr := ringRouteRead(t, ctx, members[0], pins, false, ids); strings.Contains(stderr, ringRouteUntrustedLine) || strings.Contains(stderr, "WARN") {
			t.Errorf("a pin per member still printed a line: %q", stderr)
		}
	})
}
