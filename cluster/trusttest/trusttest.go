// Package trusttest gives the tests outside package cluster what its own tests have in
// trust_testkit_test.go: a fixed node key per member id, a fixed anchor, and the completion of a
// hand-built membership command with the trust fields the state machine reads. It is imported by
// test files only. The two copies exist because a test inside package cluster cannot import a
// package that imports cluster.
package trusttest

import (
	"crypto/ed25519"
	"crypto/sha256"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// Key is the node key of test member id: the same id gives the same key on every run.
func Key(id string) ed25519.PrivateKey {
	seed := sha256.Sum256([]byte("hoarddb test node key " + id))
	return ed25519.NewKeyFromSeed(seed[:])
}

// Public is the public half of Key(id).
func Public(id string) []byte { return []byte(Key(id).Public().(ed25519.PublicKey)) }

// Anchor is the anchor key of the test clusters.
func Anchor() ed25519.PrivateKey { return Key("\x00anchor") }

// AnchorKeyID is the cluster identity of a cluster founded with Anchor.
func AnchorKeyID() string { return cluster.KeyID(Anchor().Public().(ed25519.PublicKey)) }

// Genesis is the genesis record that founds clusterID with the member (id, incarnation, addr),
// and Anchor's signature over it.
func Genesis(clusterID [16]byte, id string, incarnation int64, addr string) (record, signature []byte, err error) {
	record, err = cluster.EncodeGenesis(cluster.GenesisRecord{ClusterID: clusterID, AnchorKey: Anchor().Public().(ed25519.PublicKey), Rule: cluster.GenesisRuleVoters,
		Founders: []cluster.TrustRow{{ID: id, PublicKey: Public(id), Incarnation: incarnation, DataAddr: addr}}})
	if err != nil {
		return nil, nil, err
	}
	return record, cluster.SignGenesis(Anchor(), record), nil
}

// signer is the voter that signs for the tests: the first voter of st whose committed key is its
// test key.
func signer(st cluster.ClusterState) string {
	for _, id := range st.Voters {
		if key, ok := st.MemberKey(id); ok && string(key) == string(Public(id)) {
			return id
		}
	}
	return "n1"
}

func sigs(st cluster.ClusterState, e cluster.LedgerEntry) []byte {
	by := signer(st)
	return cluster.LedgerSigsElement([]cluster.LedgerSignature{cluster.SignLedgerEntry(Key(by), by, st.ClusterID, len(st.Ledger), e)})
}

// Complete returns body with the trust fields of a membership command the test did not write: the
// genesis record of a BOOTSTRAP, a joiner's key, and a voter's signature over the ledger entry the
// command appends to st. A body that already carries a field keeps it, and a body of another kind
// is returned as it is.
func Complete(st cluster.ClusterState, kind byte, body []byte) []byte {
	doc := bsoncore.Document(body)
	if doc.Validate() != nil {
		return body
	}
	has := func(key string) bool { _, err := doc.LookupErr(key); return err == nil }
	text := func(d bsoncore.Document, key string) string {
		if v, err := d.LookupErr(key); err == nil && v.Type == bson.TypeString {
			return v.StringValue()
		}
		return ""
	}
	number := func(d bsoncore.Document, key string) int64 {
		if v, err := d.LookupErr(key); err == nil && v.Type == bson.TypeInt64 {
			return v.Int64()
		}
		return 0
	}
	with := func(extra ...[]byte) []byte {
		elems := append([]byte(nil), body[4:len(body)-1]...)
		for _, e := range extra {
			elems = append(elems, e...)
		}
		return bsoncore.BuildDocument(nil, elems)
	}
	id := text(doc, "id")
	switch kind {
	case cluster.CommandBootstrap:
		self, err := doc.LookupErr("self")
		rawID, idErr := doc.LookupErr("cluster_id")
		if has("genesis") || err != nil || self.Type != bson.TypeEmbeddedDocument || idErr != nil || rawID.Type != bson.TypeBinary {
			return body
		}
		_, idBytes := rawID.Binary()
		var clusterID [16]byte
		copy(clusterID[:], idBytes)
		record, signature, err := Genesis(clusterID, text(self.Document(), "id"), number(self.Document(), "incarnation"), text(self.Document(), "data_addr"))
		if err != nil {
			return body
		}
		return with(bsoncore.AppendBinaryElement(nil, "genesis", bsontype.BinaryGeneric, record), bsoncore.AppendBinaryElement(nil, "genesis_sig", bsontype.BinaryGeneric, signature))
	case cluster.CommandRegisterMember:
		if has("public_key") || has("sigs") {
			return body
		}
		row := cluster.TrustRow{ID: id, PublicKey: Public(id), Incarnation: number(doc, "incarnation"), DataAddr: text(doc, "data_addr")}
		return with(bsoncore.AppendBinaryElement(nil, "public_key", bsontype.BinaryGeneric, row.PublicKey), sigs(st, cluster.LedgerEntry{Kind: cluster.LedgerAdmit, Row: row}))
	case cluster.CommandSetVoters:
		voting, err := doc.LookupErr("voting")
		if has("sigs") || err != nil || voting.Type != bson.TypeBoolean {
			return body
		}
		return with(sigs(st, cluster.LedgerEntry{Kind: cluster.LedgerVoter, ID: id, Voting: voting.Boolean()}))
	case cluster.CommandSetMemberState:
		if text(doc, "state") == cluster.MemberRemoved.String() {
			if has("sigs") {
				return body
			}
			return with(sigs(st, cluster.LedgerEntry{Kind: cluster.LedgerRemove, ID: id}))
		}
		key, known := st.MemberKey(id)
		if !known || !has("incarnation") || has("public_key") {
			return body
		}
		var committed cluster.Member
		for _, m := range st.Members {
			if m.ID == id {
				committed = m
			}
		}
		if number(doc, "incarnation") == committed.Incarnation {
			return body
		}
		row := cluster.TrustRow{ID: id, PublicKey: key, Incarnation: number(doc, "incarnation"), DataAddr: committed.DataAddr}
		return with(bsoncore.AppendBinaryElement(nil, "public_key", bsontype.BinaryGeneric, row.PublicKey), sigs(st, cluster.LedgerEntry{Kind: cluster.LedgerAdmit, Row: row}))
	}
	return body
}
