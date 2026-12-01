package cluster

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// The trust chain of a cluster (replication admission spec 4.4 and 4.5). The founder mints one
// genesis record and signs it with the cluster's anchor key: that signature is the only thing the
// anchor ever makes for admission. Every later change to who is a member, and with which key, is a
// ledger entry signed by voters the entries before it establish (trust_ledger.go). A joiner that
// holds nothing but the anchor's key id replays the two and ends with the keys of every member.

// genesisVersion is the "v" field of a genesis record.
const genesisVersion = 1

// GenesisRuleVoters is the one authority rule a genesis record names: the anchor signs the
// genesis record, and every ledger entry after it is signed by voters in force at that entry.
const GenesisRuleVoters int32 = 1

// genesisDomain and ledgerDomain separate the two kinds of signed bytes, so a signature made for
// one can never be presented as the other.
const (
	genesisDomain = "hoarddb genesis v1\x00"
	ledgerDomain  = "hoarddb ledger entry v1\x00"
)

// trustKeyBytes is the size of the only key kind the ledger holds: ed25519.
const trustKeyBytes = ed25519.PublicKeySize

// TrustRow is the exact row an admission signs (spec 4.4): who the member is, where it is dialled
// and the key every peer verifies its connections against. A signature over it cannot be lifted
// onto another id, address, key or incarnation.
type TrustRow struct {
	ID string
	// PublicKey is the member's own ed25519 key, the one its serving certificate carries.
	PublicKey   []byte
	Incarnation int64
	DataAddr    string
}

// KeyID is the row's key as an operator reads and types it: SHA256:<hex>, the form a node prints
// on its start-up line.
func (r TrustRow) KeyID() string { return KeyID(r.PublicKey) }

// KeyID is the id of an ed25519 public key, the same form for a member's key and for the anchor's:
// SHA256:<64 hex characters> of the key bytes. The anchor's key id is the cluster's identity.
//
// It is transport.Fingerprint's form, computed here because the state machine names a key in a
// refusal and must not reach into the transport for it (TestAKeyIDIsTheTransportsFingerprint).
func KeyID(publicKey []byte) string {
	sum := sha256.Sum256(publicKey)
	return "SHA256:" + hex.EncodeToString(sum[:])
}

func (r TrustRow) equal(other TrustRow) bool {
	return r.ID == other.ID && bytes.Equal(r.PublicKey, other.PublicKey) && r.Incarnation == other.Incarnation && r.DataAddr == other.DataAddr
}

// GenesisRecord is what the anchor signs at founding: the cluster it founds, the anchor's own
// public key, the founding member rows and the authority rule. It is public material only.
type GenesisRecord struct {
	ClusterID [16]byte
	// AnchorKey is the anchor's ed25519 public key. Its KeyID is what a joiner is started with.
	AnchorKey []byte
	Rule      int32
	Founders  []TrustRow
}

func trustRefusal(format string, args ...any) error {
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(format, args...)}
}

func appendTrustRow(dst []byte, row TrustRow) []byte {
	dst = bsoncore.AppendStringElement(dst, "id", row.ID)
	dst = bsoncore.AppendBinaryElement(dst, "public_key", bsontype.BinaryGeneric, row.PublicKey)
	dst = bsoncore.AppendInt64Element(dst, "incarnation", row.Incarnation)
	return bsoncore.AppendStringElement(dst, "data_addr", row.DataAddr)
}

// checkTrustRow refuses a row no member can have: an empty or over-long id or address, a key that
// is not an ed25519 key, or an incarnation below the first.
func checkTrustRow(row TrustRow) error {
	switch {
	case row.ID == "" || len(row.ID) > MaxMemberTextBytes:
		return trustRefusal("a member id is 1 to %d bytes, and this one is %d", MaxMemberTextBytes, len(row.ID))
	case row.DataAddr == "" || len(row.DataAddr) > MaxMemberTextBytes:
		return trustRefusal("member %q has an address of %d bytes; an address is 1 to %d bytes", row.ID, len(row.DataAddr), MaxMemberTextBytes)
	case len(row.PublicKey) != trustKeyBytes:
		return trustRefusal("member %q has a public key of %d bytes; a node key is an ed25519 key of %d bytes", row.ID, len(row.PublicKey), trustKeyBytes)
	case row.Incarnation < 1:
		return trustRefusal("member %q has incarnation %d; the first incarnation is 1", row.ID, row.Incarnation)
	}
	return nil
}

func readTrustRow(f *stateFields) (TrustRow, error) {
	var row TrustRow
	var err error
	if row.ID, err = f.str("id"); err != nil {
		return row, err
	}
	if row.PublicKey, err = f.binary("public_key", trustKeyBytes); err != nil {
		return row, err
	}
	if row.Incarnation, err = f.int64("incarnation"); err != nil {
		return row, err
	}
	if row.DataAddr, err = f.str("data_addr"); err != nil {
		return row, err
	}
	return row, checkTrustRow(row)
}

// EncodeGenesis writes the canonical bytes of a genesis record, the bytes the anchor signs. It
// refuses a record with no founder, a wrong key size or an unknown rule.
func EncodeGenesis(record GenesisRecord) ([]byte, error) {
	if len(record.AnchorKey) != trustKeyBytes {
		return nil, trustRefusal("the anchor key is %d bytes; an anchor key is an ed25519 key of %d bytes", len(record.AnchorKey), trustKeyBytes)
	}
	if record.Rule != GenesisRuleVoters {
		return nil, trustRefusal("genesis authority rule %d is not a rule this build knows (it knows rule %d)", record.Rule, GenesisRuleVoters)
	}
	if len(record.Founders) == 0 {
		return nil, trustRefusal("a genesis record names the founding member, and this one names none")
	}
	founders := make([][]byte, len(record.Founders))
	for i, row := range record.Founders {
		if err := checkTrustRow(row); err != nil {
			return nil, err
		}
		if i > 0 && row.ID <= record.Founders[i-1].ID {
			return nil, trustRefusal("genesis founders are sorted by id and each listed once; %q follows %q", row.ID, record.Founders[i-1].ID)
		}
		founders[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bsoncore.BuildDocument(nil, appendTrustRow(nil, row)))
	}
	var body []byte
	body = bsoncore.AppendInt32Element(body, "v", genesisVersion)
	body = bsoncore.AppendBinaryElement(body, "cluster_id", bsontype.BinaryGeneric, record.ClusterID[:])
	body = bsoncore.AppendBinaryElement(body, "anchor_key", bsontype.BinaryGeneric, record.AnchorKey)
	body = bsoncore.AppendInt32Element(body, "rule", record.Rule)
	body = bsoncore.AppendArrayElement(body, "founders", bsoncore.BuildDocument(nil, bytes.Join(founders, nil)))
	return bsoncore.BuildDocument(nil, body), nil
}

// DecodeGenesis reads the bytes EncodeGenesis writes and refuses everything else: one accepted
// byte string per record, so the bytes a signature covers are the bytes a reader acted on.
func DecodeGenesis(raw []byte) (GenesisRecord, error) {
	var record GenesisRecord
	top, err := newStateFields("genesis record", bsoncore.Document(raw))
	if err != nil {
		return record, err
	}
	version, err := top.int32("v")
	if err != nil {
		return record, err
	}
	if version != genesisVersion {
		return record, trustRefusal("genesis record version %d is not supported: this build reads version %d", version, genesisVersion)
	}
	id, err := top.binary("cluster_id", len(record.ClusterID))
	if err != nil {
		return record, err
	}
	copy(record.ClusterID[:], id)
	if record.AnchorKey, err = top.binary("anchor_key", trustKeyBytes); err != nil {
		return record, err
	}
	if record.Rule, err = top.int32("rule"); err != nil {
		return record, err
	}
	err = top.rows("founders", bson.TypeEmbeddedDocument, func(_ int, rowBytes []byte) error {
		f, err := newStateFields("genesis founder", bsoncore.Document(rowBytes))
		if err != nil {
			return err
		}
		row, err := readTrustRow(f)
		if err != nil {
			return err
		}
		record.Founders = append(record.Founders, row)
		return f.finish()
	})
	if err != nil {
		return record, err
	}
	if err := top.finish(); err != nil {
		return record, err
	}
	canonical, err := EncodeGenesis(record)
	if err != nil {
		return record, err
	}
	if !bytes.Equal(canonical, raw) {
		return record, trustRefusal("the genesis record is not in its canonical form: write it with EncodeGenesis")
	}
	return record, nil
}

// SignGenesis is the anchor's one admission signature: over the record's canonical bytes.
func SignGenesis(anchor ed25519.PrivateKey, record []byte) []byte {
	return ed25519.Sign(anchor, append([]byte(genesisDomain), record...))
}

// VerifyGenesis decodes a genesis record and checks the signature against the anchor key the
// record itself names. It proves the record is whole and was signed by that key; whether that key
// is the cluster's anchor is the caller's question (a joiner compares its key id with the one it
// was started with, ReplayLedger).
func VerifyGenesis(raw, signature []byte) (GenesisRecord, error) {
	record, err := DecodeGenesis(raw)
	if err != nil {
		return record, err
	}
	if len(signature) != ed25519.SignatureSize || !ed25519.Verify(ed25519.PublicKey(record.AnchorKey), append([]byte(genesisDomain), raw...), signature) {
		return record, trustRefusal("the genesis record's signature does not verify against the anchor key it names (%s): the record was changed after it was signed, or it was never signed by that key", KeyID(record.AnchorKey))
	}
	return record, nil
}
