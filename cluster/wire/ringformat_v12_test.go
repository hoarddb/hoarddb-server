package wire

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// v12Dir is a ring directory a v1.2 build wrote: the one marker v1.2 left (format 14) over a store.
func v12Dir(t *testing.T) string {
	t.Helper()
	dir := ru1Written(t)
	ru1SetFormat(t, dir, 14)
	return dir
}

// TestV12RingDirectoryRefusedAtTheMarker: a single node and a member are refused with the same
// text, naming hoardDB 1.2, before any store, log or snapshot is read, and nothing in the
// directory is touched. replace-node is not offered, because every 1.3 node refuses a 1.2
// directory. Against: a build that reads format 14 and refuses a snapshot late.
func TestV12RingDirectoryRefusedAtTheMarker(t *testing.T) {
	for _, member := range []bool{false, true} {
		name := map[bool]string{false: "single node", true: "member"}[member]
		t.Run(name, func(t *testing.T) {
			dir := v12Dir(t)
			before := treeDigest(t, dir)
			cfg := NodeConfig{Dir: dir}
			if member {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
				cfg = vouchedTestConfig(t, NodeConfig{Dir: dir, NodeID: "n1", Cluster: &ClusterOptions{
					Listener: listener, InsecureTestOnly: true, RaftLogger: hclog.NewNullLogger()}})
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			node, err := OpenNode(ctx, cfg)
			if err == nil {
				_ = node.Close()
				t.Fatal("a v1.3 build opened a v1.2 ring directory")
			}
			var refusal *RingFormatV12Refusal
			if !errors.As(err, &refusal) {
				t.Fatalf("OpenNode = %v, want a *RingFormatV12Refusal", err)
			}
			data := filepath.Dir(dir)
			for _, want := range []string{
				"the ring data directory " + dir + " was written by hoardDB 1.2 (ring format 14), and hoardDB 1.3 cannot open it",
				"there is no upgrade path from 1.2",
				"Nothing in the directory was read, changed or deleted",
				"Start this node on an empty data directory (move " + data + " aside",
				"the replace-node command cannot help",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal lacks %q:\n%s", want, err)
				}
			}
			if after := treeDigest(t, dir); !reflect.DeepEqual(before, after) {
				t.Error("the refused open changed the directory")
			}
		})
	}
}

// TestFollowingTheV12AdviceStarts: the node moved to an empty data directory starts, marks it with
// this build's format and serves.
func TestFollowingTheV12AdviceStarts(t *testing.T) {
	old := v12Dir(t)
	if node, err := ru1Open(t, old, nil, nil); err == nil {
		ru1Close(t, node)
		t.Fatal("the v1.2 directory opened")
	}
	fresh := filepath.Join(t.TempDir(), "ring")
	node := ru1MustOpen(t, fresh, nil, nil)
	defer ru1Close(t, node)
	// The directory is marked with the lowest level's format at open, and the lone node's founding
	// raises the marker to the format of the cluster version it founds, which is this build's level.
	want := ringFormatLineOf(ringFormatOfLevel[cluster.StateLevel])
	if got, _ := ru1File(t, filepath.Join(fresh, ringFormatFile)); got != want {
		t.Fatalf("a fresh directory is marked %q, want %q (the format of the level the node founds)", got, want)
	}
}
