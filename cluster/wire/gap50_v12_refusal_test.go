package wire

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// wantV12Refusal is challenge-response spec §3.6's text, one for a single node and a member, naming the fix: the ring
// directory, what wrote it, that nothing was touched, and the data directory to move aside.
func wantV12Refusal(ringDir string) string {
	return "the ring data directory " + ringDir + " was written by hoardDB 1.2 (ring format 14), and hoardDB 1.3 cannot open it: " +
		"logins became a challenge-response exchange and the cluster state changed, and there is no upgrade path from 1.2. " +
		"Nothing in the directory was read, changed or deleted. Start this node on an empty data directory (move " + filepath.Dir(ringDir) +
		" aside; keep it if you want the data, which only hoardDB 1.2 can read), set HOARDDB_ROOT_PASSWORD, and create the other accounts again. " +
		"In a cluster, do this on every node and form the cluster again; the replace-node command cannot help, because every 1.3 node refuses a 1.2 directory"
}

// TestV12RefusalTextIsExactAtTheMarker pins challenge-response spec §3.6: a ring directory whose FORMAT names
// format 14, the format v1.2 shipped at, is refused at the marker with RingFormatV12Refusal, on a
// single node and on a member alike, before any store, log or snapshot is read; the start's first
// look (RefuseFinalizedRingDir) refuses it the same way, and nothing in the directory changes.
func TestV12RefusalTextIsExactAtTheMarker(t *testing.T) {
	for _, member := range []bool{false, true} {
		dir := copyRingFixture(t)
		mustWrite(t, filepath.Join(dir, ringFormatFile), "hoarddb ring format 14\n")
		before := treeDigest(t, dir)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		node, err := OpenNode(ctx, nodeConfigFor(t, dir, member))
		cancel()
		if err == nil {
			_ = node.Close()
			t.Fatalf("member=%v: a v1.2 ring directory opened", member)
		}
		var refusal *RingFormatV12Refusal
		if !errors.As(err, &refusal) {
			t.Fatalf("member=%v: OpenNode = %v, want a *RingFormatV12Refusal", member, err)
		}
		if got := refusal.Error(); got != wantV12Refusal(dir) {
			t.Errorf("member=%v: refusal text\n got %q\nwant %q", member, got, wantV12Refusal(dir))
		}

		after := treeDigest(t, dir)
		if len(after) != len(before) {
			t.Fatalf("member=%v: the refusal changed the directory: before %v, after %v", member, before, after)
		}
		for path, digest := range before {
			if after[path] != digest {
				t.Errorf("member=%v: %s changed under the refusal", member, path)
			}
		}
	}
}
