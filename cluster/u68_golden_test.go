package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func u68Hash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// TestU68BodiesGoldenBytes: [GUARD any byte change in a command body]. The Raft command
// bodies and the state encoding must stay byte-identical across the BSON library swap.
func TestU68BodiesGoldenBytes(t *testing.T) {
	var clusterID [16]byte
	for i := range clusterID {
		clusterID[i] = byte(0xA0 + i)
	}
	placing := make([]byte, 1024)
	for i := range placing {
		placing[i] = byte(i * 7)
	}
	self := Member{ID: "node-a", Incarnation: 42, DataAddr: "node-a:7000"}
	witness := self
	witness.Witness = true
	raw := func(name string, body []byte) [2]string { return [2]string{name, u68Hash(body)} }
	state, err := EncodeClusterState(stateFull())
	if err != nil {
		t.Fatal(err)
	}
	// The trust fields are signatures, and ed25519 signs deterministically, so their bytes are
	// as fixed as the rest: the founder's genesis record under the test anchor, and node-a's
	// signature over each ledger entry at position 0 of this cluster's ledger.
	genesis, genesisSig := trustGenesisRecord(clusterID, self.ID, self.Incarnation, self.DataAddr)
	witness.PublicKey = trustPublic(witness.ID)
	sign := func(e LedgerEntry) []LedgerSignature {
		return []LedgerSignature{SignLedgerEntry(trustKey("node-a"), "node-a", clusterID, 0, e)}
	}
	for _, c := range [][2]string{
		raw("bootstrap", BootstrapBody(clusterID, self, 1, genesis, genesisSig)),
		raw("bootstrap-witness", BootstrapBody(clusterID, witness, 1, genesis, genesisSig)),
		raw("register", RegisterMemberBody(witness, placing, StateRange{Min: 1, Max: 1, Writes: 1}, sign(LedgerEntry{Kind: LedgerAdmit, Row: witness.TrustRow()}))),
		raw("voters-on", SetVotersBody("node-a", true, sign(LedgerEntry{Kind: LedgerVoter, ID: "node-a", Voting: true}))),
		raw("voters-off", SetVotersBody("node-a", false, sign(LedgerEntry{Kind: LedgerVoter, ID: "node-a", Voting: false}))),
		raw("remove", RemoveMemberBody("node-a", sign(LedgerEntry{Kind: LedgerRemove, ID: "node-a"}))),
		raw("state-full", state),
		raw("state-given-order", encodeClusterStateInGivenOrder(stateFull())),
	} {
		if want, ok := u68Golden[c[0]]; !ok || want != c[1] {
			t.Errorf("%s: sha256 %s, want %s", c[0], c[1], want)
		}
	}
}

var u68Golden = map[string]string{
	"bootstrap":         "c3deb8e492f6c4952195e85efc332197deed805eb2e975de3c337fd30bab636d",
	"bootstrap-witness": "db21ccb82ecc7bc71c63204bed05eec1f455987c6f6a94c9bd327b842a5da9f3",
	"register":          "f84b603b022cc68666183639ab210a3f19d0b337563427c1f33109a3e3070fc0",
	"voters-on":         "adeb5c11c402245ce1e9a688e5ef57f33175aa59fb017a682a89c00fba10eda9",
	"voters-off":        "bd79637cdde845b0db517336e85fb3e34266cdad391de8547d83282a3e9bc5ca",
	"remove":            "fc71cb129f7af6db065162fadd205df25d67f5c62980a6bb2e5ec8f0b2400dba",
	"state-full":        "e555e515fe4d2cc4c017707195e5be7d36bf1a0fc14c3a4a60ea95a8bf4ac45d",
	"state-given-order": "e555e515fe4d2cc4c017707195e5be7d36bf1a0fc14c3a4a60ea95a8bf4ac45d",
}
