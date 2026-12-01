package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
)

// legacyPeer and legacyMembershipFile are the two records as a binary from
// before the sealed flag declares them: what an old node decodes a new node's
// bytes into.
type legacyPeer struct {
	ID   string `bson:"id"`
	Addr string `bson:"addr,omitempty"`
}

type legacyMembershipFile struct {
	Epoch   uint64      `json:"epoch"`
	Members []ring.Node `json:"members"`
}

// TestPeerRecordStoreClaimIsAdditiveOnTheWire: a binary from before the claim
// decodes a new node's record, a record that binary wrote reads as saying
// nothing — not as plaintext — and a plaintext node of this version says so,
// so the two are told apart.
func TestPeerRecordStoreClaimIsAdditiveOnTheWire(t *testing.T) {
	for _, claim := range []storeClaim{claimSealed, claimPlaintext} {
		encoded, err := bson.Marshal(Peer{ID: "n1", Addr: "127.0.0.1:4433", Store: claim})
		if err != nil {
			t.Fatalf("encoding a %s node's record: %v", claim, err)
		}
		said, err := bson.Raw(encoded).LookupErr("store")
		if err != nil || said.StringValue() != string(claim) {
			t.Errorf("a %s node's record says %v (%v); a node of this version always says what its store is", claim, said, err)
		}
		var old legacyPeer
		if err := bson.Unmarshal(encoded, &old); err != nil || old.ID != "n1" || old.Addr != "127.0.0.1:4433" {
			t.Errorf("a binary from before the claim cannot decode a %s node's record: %+v, %v", claim, old, err)
		}
	}

	before, err := bson.Marshal(legacyPeer{ID: "n1", Addr: "127.0.0.1:4433"})
	if err != nil {
		t.Fatalf("encoding the earlier record: %v", err)
	}
	var decoded Peer
	if err := bson.Unmarshal(before, &decoded); err != nil {
		t.Fatalf("decoding the earlier record: %v", err)
	}
	if decoded.Store != claimUnreported {
		t.Errorf("a record with no claim decoded as %q; absent must mean only that the node does not say", decoded.Store)
	}
}

// TestMembershipFileCarriesTheSealedPeers: the sealed set round-trips through
// membership.json, a file from before the field loads with none, and a binary
// from before the field still reads a file that has it.
func TestMembershipFileCarriesTheSealedPeers(t *testing.T) {
	path := filepath.Join(t.TempDir(), membershipFileName)
	members := []ring.Node{{ID: "a", Addr: "127.0.0.1:1"}, {ID: "b", Addr: "127.0.0.1:2"}}
	if err := saveMembershipRecord(path, membershipFile{Epoch: 3, Members: members, SealedPeers: []string{"b"}}); err != nil {
		t.Fatalf("saving the record: %v", err)
	}
	record, found, err := readMembershipRecord(path)
	if err != nil || !found {
		t.Fatalf("reading the record back: found=%v err=%v", found, err)
	}
	if record.Epoch != 3 || len(record.Members) != 2 || !slices.Equal(record.SealedPeers, []string{"b"}) {
		t.Errorf("the record did not round-trip: %+v", record)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	var old legacyMembershipFile
	if err := json.Unmarshal(raw, &old); err != nil || old.Epoch != 3 || len(old.Members) != 2 {
		t.Errorf("a pre-flag binary cannot read a membership file with sealed peers: %+v, %v", old, err)
	}

	if err := saveMembershipRecord(path, membershipFile{Epoch: 4, Members: members}); err != nil {
		t.Fatalf("saving a record with no sealed peers: %v", err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	if strings.Contains(string(raw), "sealed_peers") {
		t.Errorf("a record with no sealed peers writes the key, changing the file a plaintext cluster keeps: %s", raw)
	}
	record, _, err = readMembershipRecord(path)
	if err != nil || len(record.SealedPeers) != 0 {
		t.Errorf("a file with no sealed peers loaded some: %+v, %v", record, err)
	}
}

// TestSealedNodeRemembersItsSealedPeersAcrossARestart: what a node learnt is
// in membership.json, and a restart reads it back — with the peer down, so
// nothing but the file could have told it.
func TestSealedNodeRemembersItsSealedPeersAcrossARestart(t *testing.T) {
	tc := newMixedCluster(t, 2, "on", "on")
	defer tc.stop()
	first := tc.nodes[0].server.core.cluster
	deadline := time.Now().Add(15 * time.Second)
	for !first.sealedPeers.knowledge(tc.addrs[1]).sealed() {
		if time.Now().After(deadline) {
			t.Fatalf("node 1 never learnt that node 2 is sealed")
		}
		time.Sleep(50 * time.Millisecond)
	}
	record, found, err := readMembershipRecord(first.membershipPath())
	if err != nil || !found {
		t.Fatalf("reading node 1's membership record: found=%v err=%v", found, err)
	}
	if !slices.Equal(record.SealedPeers, []string{tc.addrs[1]}) {
		t.Fatalf("node 1's membership record names %v as sealed, want [%s]", record.SealedPeers, tc.addrs[1])
	}

	_ = tc.nodes[1].client.Close()
	tc.nodes[1].client = nil
	if err := tc.nodes[1].server.Stop(); err != nil {
		t.Fatalf("stopping node 2: %v", err)
	}
	tc.nodes[1].server = nil

	restarted := tc.restartNode(0).server.core.cluster
	if known := restarted.sealedPeers.knowledge(tc.addrs[1]); !known.sealed() {
		t.Errorf("after a restart with node 2 down, node 1 knows it as %+v; the record on disk says sealed", known)
	}
}
