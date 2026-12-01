package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// foreignSnapshotWrite writes a snapshot into dir's raft snapshot store as the library would, with
// its header version raised by one: the file itself passes the store's checksum, so the refusal is
// a build difference and not damage.
func foreignSnapshotWrite(t *testing.T, dir string) {
	t.Helper()
	raw, err := cluster.EncodeSnapshot(cluster.ClusterState{ClusterVersion: 1, Epoch: 1, StateSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	raw[4]++ // the header's version byte
	binary.BigEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], crc32.MakeTable(crc32.Castagnoli)))
	store, err := hraft.NewFileSnapshotStoreWithLogger(filepath.Join(dir, "raft", "snapshots"), 2, hclog.NewNullLogger())
	if err != nil {
		t.Fatal(err)
	}
	sink, err := store.Create(1, 1_000_000, 1_000, hraft.Configuration{}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestASingleNodesOwnSnapshotRefusalNamesNoMemberAction (BUG-0890): the operator of a node without
// cluster.enabled, refused at start because its own newest snapshot is not one this build reads, is
// told to keep its directory, not to run the member's replace procedure. Break: RaftConfig.Member
// left unset by openRaft, or one text for both kinds of node.
func TestASingleNodesOwnSnapshotRefusalNamesNoMemberAction(t *testing.T) {
	dir := cvClosedNode(t)
	foreignSnapshotWrite(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err == nil {
		_ = node.Close()
		t.Fatal("OpenNode opened a directory whose newest snapshot this build cannot read")
	}
	var foreign *cluster.ForeignSnapshotError
	if !errors.As(err, &foreign) {
		t.Fatalf("the refusal is not a *cluster.ForeignSnapshotError, so the process would not exit 70: %v", err)
	}
	text := err.Error()
	if !strings.Contains(text, "is version 2 and this build reads version 1") {
		t.Errorf("the refusal does not name the difference it found:\n%s", text)
	}
	for _, banned := range []string{"'replace-node <node>", "on any member"} {
		if strings.Contains(text, banned) {
			t.Errorf("a single node is told %q, and it has no member to run that on:\n%s", banned, text)
		}
	}
	if !strings.Contains(text, "keep it, and report this line") {
		t.Errorf("the refusal does not tell a single node to keep its directory:\n%s", text)
	}
}
