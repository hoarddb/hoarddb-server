package cluster

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"slices"
	"strconv"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// How the trust chain lives in ClusterState. The genesis record is committed by BOOTSTRAP; every
// command that changes a member's key or address, the voters, or deletes a row carries the
// signatures of voters in force and appends one ledger entry, in the same apply that changes the
// row. So the ledger and the rows cannot disagree: replaying TrustLedger gives exactly the keys and
// voters the state holds (TestTheLedgerReplaysToTheStateItWasCommittedWith).

// TrustLedger is the ledger a member hands a joiner: the genesis record and every entry since.
func (s ClusterState) TrustLedger() Ledger {
	return Ledger{Genesis: s.Genesis, GenesisSig: s.GenesisSig, Entries: s.Ledger}
}

// AnchorKeyID is the cluster's identity, the key id of the anchor that signed its genesis record:
// what a joining node is started with. It is empty for a state that holds no genesis record.
func (s ClusterState) AnchorKeyID() string {
	record, err := DecodeGenesis(s.Genesis)
	if err != nil {
		return ""
	}
	return KeyID(record.AnchorKey)
}

// MemberKey is the committed key of member id, none for a removed member.
func (s *ClusterState) MemberKey(id string) ([]byte, bool) {
	i, ok := s.memberIndex(id)
	// A removed row keeps its key as a tombstone for the ledger's replay, but the removal revoked
	// it: no committed-mode lookup believes it.
	if !ok || len(s.Members[i].PublicKey) == 0 || s.Members[i].State == MemberRemoved {
		return nil, false
	}
	return s.Members[i].PublicKey, true
}

// TrustRow is the member's row as an admission signs it.
func (m Member) TrustRow() TrustRow {
	return TrustRow{ID: m.ID, PublicKey: m.PublicKey, Incarnation: m.Incarnation, DataAddr: m.DataAddr}
}

// signedEntry reads the command's signatures into e and verifies it as the next entry of this
// state's ledger. It changes nothing; the caller appends the entry when it changes the row.
func (s *ClusterState) signedEntry(f *commandFields, e LedgerEntry) (LedgerEntry, error) {
	rows, err := f.documents("sigs")
	if err != nil {
		return e, err
	}
	for _, row := range rows {
		signer, err := row.nonEmpty("signer")
		if err != nil {
			return e, err
		}
		sig, err := row.sizedBinary("sig", ed25519.SignatureSize, "a signature")
		if err != nil {
			return e, err
		}
		if err := row.finish(); err != nil {
			return e, err
		}
		e.Signatures = append(e.Signatures, LedgerSignature{Signer: signer, Sig: sig})
	}
	return e, verifyLedgerEntry(s.ClusterID, len(s.Ledger), e, s.Voters, s.MemberKey)
}

// appendLedger adds e to a copy of the ledger: clone shares the slice with the state the command
// was applied to, which a refused command must leave untouched.
func (s *ClusterState) appendLedger(e LedgerEntry) {
	s.Ledger = append(slices.Clip(s.Ledger), e)
}

// sizedBinary returns a generic-subtype binary of exactly size bytes, copied; what names the
// thing in the refusal.
func (f *commandFields) sizedBinary(key string, size int, what string) ([]byte, error) {
	raw, err := f.varBinary(key)
	if err != nil {
		return nil, err
	}
	if len(raw) != size {
		return nil, commandRefusal(CodeInvalidArgument, "%s field %q is %d bytes, and %s is %d bytes", f.where, key, len(raw), what, size)
	}
	return raw, nil
}

// varBinary returns a generic-subtype binary of any length, copied.
func (f *commandFields) varBinary(key string) ([]byte, error) {
	v, ok, err := f.find(key, bson.TypeBinary)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, f.missing(key)
	}
	if len(v.Data) < 5 || v.Data[4] != 0 || int(binary.LittleEndian.Uint32(v.Data)) != len(v.Data)-5 {
		return nil, commandRefusal(CodeInvalidArgument, "%s field %q must be generic binary whose length prefix matches its bytes", f.where, key)
	}
	return slices.Clone(v.Data[5:]), nil
}

// publicKey reads a member's ed25519 public key.
func (f *commandFields) publicKey() ([]byte, error) {
	return f.sizedBinary("public_key", trustKeyBytes, "an ed25519 node key")
}

// LedgerSigsElement is the "sigs" field of a command that appends a ledger entry.
func LedgerSigsElement(sigs []LedgerSignature) []byte {
	rows := make([][]byte, len(sigs))
	for i, sig := range sigs {
		rows[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bodyDoc(
			bsoncore.AppendStringElement(nil, "signer", sig.Signer),
			bsoncore.AppendBinaryElement(nil, "sig", bsontype.BinaryGeneric, sig.Sig),
		))
	}
	return bsoncore.AppendArrayElement(nil, "sigs", bodyDoc(rows...))
}

// applyGenesis checks BOOTSTRAP's genesis record against the rest of the command and returns the
// founder's key. The record must be signed by the anchor it names, found the cluster the command
// mints, and name exactly the bootstrapping node, with the row the command registers.
func applyGenesis(genesis, signature []byte, clusterID []byte, founder TrustRow) ([]byte, error) {
	record, err := VerifyGenesis(genesis, signature)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(record.ClusterID[:], clusterID) {
		return nil, trustRefusal("the genesis record founds cluster %x and BOOTSTRAP mints cluster %x: the record is for another cluster", record.ClusterID[:4], clusterID[:4])
	}
	if len(record.Founders) != 1 {
		return nil, trustRefusal("the genesis record names %d founders: a cluster is founded by the one node that bootstraps it", len(record.Founders))
	}
	founder.PublicKey = record.Founders[0].PublicKey
	if !record.Founders[0].equal(founder) {
		return nil, trustRefusal("the genesis record's founder is %q at %s, incarnation %d, and BOOTSTRAP registers %q at %s, incarnation %d: the record must name the row it founds",
			record.Founders[0].ID, record.Founders[0].DataAddr, record.Founders[0].Incarnation, founder.ID, founder.DataAddr, founder.Incarnation)
	}
	return founder.PublicKey, nil
}
