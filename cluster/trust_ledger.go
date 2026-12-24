package cluster

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"encoding/binary"
	"maps"
	"slices"
	"strconv"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The admission ledger: every change, after the genesis record, to who is a member, with which
// key, and who votes. It is what a member hands a joiner and it is committed state, so a snapshot
// carries it. Its size is O(admissions + voter changes), never O(buckets).

// The kinds of ledger entry.
const (
	// LedgerAdmit gives id a key at an incarnation: a first registration, or the return of an
	// identity under a higher incarnation (replace-node).
	LedgerAdmit int32 = 1
	// LedgerVoter adds id to the voters or takes it out.
	LedgerVoter int32 = 2
	// LedgerRemove deletes id's row.
	LedgerRemove int32 = 3
)

// maxLedgerSignatures bounds the signatures of one entry: at most one per voter, and a cluster has
// at most five (cluster.voters is 3 or 5).
const maxLedgerSignatures = 5

// LedgerSignature is one voter's signature over a ledger entry.
type LedgerSignature struct {
	// Signer is the member id of the voter that signed.
	Signer string
	Sig    []byte
}

// LedgerEntry is one row of the ledger. Row is set for LedgerAdmit; ID for the other two kinds;
// Voting for LedgerVoter.
type LedgerEntry struct {
	Kind       int32
	Row        TrustRow
	ID         string
	Voting     bool
	Signatures []LedgerSignature
}

// Subject is the member id the entry is about.
func (e LedgerEntry) Subject() string {
	if e.Kind == LedgerAdmit {
		return e.Row.ID
	}
	return e.ID
}

// ledgerSignaturesNeeded is how many voters in force must have signed an entry. It is one in this
// step: the leader that proposes the entry signs it, and it is a voter. Countersigned admission
// (the build's step 5) raises it to a majority of voters; until then one voter's key is enough to
// extend a ledger, and the replay a joiner runs is only as strong as that.
func ledgerSignaturesNeeded(int) int { return 1 }

// appendLedgerContent writes the fields a signature covers, in their one order.
func appendLedgerContent(dst []byte, e LedgerEntry) []byte {
	dst = bsoncore.AppendInt32Element(dst, "kind", e.Kind)
	switch e.Kind {
	case LedgerAdmit:
		return appendTrustRow(dst, e.Row)
	case LedgerVoter:
		dst = bsoncore.AppendStringElement(dst, "id", e.ID)
		return bsoncore.AppendBooleanElement(dst, "voting", e.Voting)
	default:
		return bsoncore.AppendStringElement(dst, "id", e.ID)
	}
}

// ledgerSigningBytes is what a voter signs for the entry at position n of the ledger of cluster
// clusterID: the cluster and the position bind the signature to one place in one ledger, so a
// signed entry can be neither replayed later nor moved, and the content binds it to the exact row.
func ledgerSigningBytes(clusterID [16]byte, n int, e LedgerEntry) []byte {
	signed := append([]byte(ledgerDomain), clusterID[:]...)
	signed = binary.BigEndian.AppendUint64(signed, uint64(n))
	return append(signed, bsoncore.BuildDocument(nil, appendLedgerContent(nil, e))...)
}

// SignLedgerEntry is signer's signature over e as entry n of clusterID's ledger.
func SignLedgerEntry(key ed25519.PrivateKey, signer string, clusterID [16]byte, n int, e LedgerEntry) LedgerSignature {
	return LedgerSignature{Signer: signer, Sig: ed25519.Sign(key, ledgerSigningBytes(clusterID, n, e))}
}

// checkLedgerEntry refuses an entry whose shape no writer produces.
func checkLedgerEntry(e LedgerEntry) error {
	switch e.Kind {
	case LedgerAdmit:
		if err := checkTrustRow(e.Row); err != nil {
			return err
		}
	case LedgerVoter, LedgerRemove:
		if e.ID == "" || len(e.ID) > MaxMemberTextBytes {
			return trustRefusal("a ledger entry names a member id of 1 to %d bytes, and this one is %d", MaxMemberTextBytes, len(e.ID))
		}
	default:
		return trustRefusal("ledger entry kind %d is not a kind: 1 admits a member, 2 changes a voter, 3 removes a member", e.Kind)
	}
	if len(e.Signatures) == 0 || len(e.Signatures) > maxLedgerSignatures {
		return trustRefusal("the ledger entry for %q carries %d signatures; an entry carries 1 to %d, one per voter that signed", e.Subject(), len(e.Signatures), maxLedgerSignatures)
	}
	for i, sig := range e.Signatures {
		if sig.Signer == "" || len(sig.Signer) > MaxMemberTextBytes || len(sig.Sig) != ed25519.SignatureSize {
			return trustRefusal("the ledger entry for %q has a malformed signature: a signature names its signer and is %d bytes", e.Subject(), ed25519.SignatureSize)
		}
		if i > 0 && sig.Signer <= e.Signatures[i-1].Signer {
			return trustRefusal("the ledger entry for %q lists signer %q after %q: signers are sorted by id and each signs once", e.Subject(), sig.Signer, e.Signatures[i-1].Signer)
		}
	}
	return nil
}

// verifyLedgerEntry is the one rule both the state machine and a joiner's replay apply to entry n:
// every signature is by a voter in force before the entry, made with that voter's committed key,
// and enough of them signed. voters is sorted; keyOf returns a member's committed key.

// No member signs its own vote: a vote is signed by a voter already in
// force, also for the leader that records itself after the leader that promoted it died
// (Raft.recordOwnVote asks another voter to sign). So every committed ledger can be pushed and
// replayed under this one rule.
func verifyLedgerEntry(clusterID [16]byte, n int, e LedgerEntry, voters []string, keyOf func(id string) ([]byte, bool)) error {
	isVoter := func(id string) bool {
		_, votes := slices.BinarySearch(voters, id)
		return votes
	}
	return verifyLedgerEntryAgainst(clusterID, n, e, ledgerVoters{isVoter: isVoter, count: len(voters)}, keyOf)
}

// ledgerVoters is the voters in force when an entry is written: who they are and how many.
type ledgerVoters struct {
	isVoter func(id string) bool
	count   int
}

// verifyLedgerEntryAgainst is verifyLedgerEntry for a caller that holds the voters as something
// other than a sorted slice.
func verifyLedgerEntryAgainst(clusterID [16]byte, n int, e LedgerEntry, voters ledgerVoters, keyOf func(id string) ([]byte, bool)) error {
	if err := checkLedgerEntry(e); err != nil {
		return err
	}
	signed := ledgerSigningBytes(clusterID, n, e)
	for _, sig := range e.Signatures {
		if !voters.isVoter(sig.Signer) {
			return trustRefusal("ledger entry %d (for %q) is signed by %q, which the entries before it do not make a voter: an entry is signed by voters in force when it is written", n, e.Subject(), sig.Signer)
		}
		key, known := keyOf(sig.Signer)
		if !known || !ed25519.Verify(ed25519.PublicKey(key), signed, sig.Sig) {
			return trustRefusal("ledger entry %d (for %q) carries a signature of voter %q that does not verify against that voter's key: the entry was changed, moved, or signed with another key", n, e.Subject(), sig.Signer)
		}
	}
	if need := ledgerSignaturesNeeded(voters.count); len(e.Signatures) < need {
		return trustRefusal("ledger entry %d (for %q) is signed by %d voters and needs %d of the %d in force", n, e.Subject(), len(e.Signatures), need, voters.count)
	}
	return nil
}

func appendLedgerEntries(entries []LedgerEntry) []byte {
	rows := make([][]byte, len(entries))
	for i, e := range entries {
		sigs := make([][]byte, len(e.Signatures))
		for j, sig := range e.Signatures {
			var doc []byte
			doc = bsoncore.AppendStringElement(doc, "signer", sig.Signer)
			doc = bsoncore.AppendBinaryElement(doc, "sig", bsontype.BinaryGeneric, sig.Sig)
			sigs[j] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(j), bsoncore.BuildDocument(nil, doc))
		}
		row := appendLedgerContent(nil, e)
		row = bsoncore.AppendArrayElement(row, "sigs", bsoncore.BuildDocument(nil, bytes.Join(sigs, nil)))
		rows[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bsoncore.BuildDocument(nil, row))
	}
	return bsoncore.BuildDocument(nil, bytes.Join(rows, nil))
}

func readLedgerEntry(raw []byte) (LedgerEntry, error) {
	var e LedgerEntry
	f, err := newStateFields("ledger entry", bsoncore.Document(raw))
	if err != nil {
		return e, err
	}
	if e.Kind, err = f.int32("kind"); err != nil {
		return e, err
	}
	switch e.Kind {
	case LedgerAdmit:
		if e.Row, err = readTrustRow(f); err != nil {
			return e, err
		}
	case LedgerVoter:
		if e.ID, err = f.str("id"); err != nil {
			return e, err
		}
		if e.Voting, err = f.boolean("voting"); err != nil {
			return e, err
		}
	case LedgerRemove:
		if e.ID, err = f.str("id"); err != nil {
			return e, err
		}
	default:
		return e, differs(trustRefusal("ledger entry kind %d is not a kind: 1 admits a member, 2 changes a voter, 3 removes a member", e.Kind),
			"holds ledger entry kind %d, which this build does not read", e.Kind)
	}
	err = f.rows("sigs", bson.TypeEmbeddedDocument, func(_ int, sigBytes []byte) error {
		sf, err := newStateFields("ledger signature", bsoncore.Document(sigBytes))
		if err != nil {
			return err
		}
		var sig LedgerSignature
		if sig.Signer, err = sf.str("signer"); err != nil {
			return err
		}
		if sig.Sig, err = sf.binary("sig", ed25519.SignatureSize); err != nil {
			return err
		}
		e.Signatures = append(e.Signatures, sig)
		return sf.finish()
	})
	if err != nil {
		return e, err
	}
	if err := f.finish(); err != nil {
		return e, err
	}
	return e, checkLedgerEntry(e)
}

// Ledger is what a member hands a joiner: the anchor-signed genesis record and every entry after
// it, in committed order.
type Ledger struct {
	Genesis    []byte
	GenesisSig []byte
	Entries    []LedgerEntry
}

// EncodeLedger writes a ledger as one document.
func EncodeLedger(l Ledger) []byte {
	var body []byte
	body = bsoncore.AppendBinaryElement(body, "genesis", bsontype.BinaryGeneric, l.Genesis)
	body = bsoncore.AppendBinaryElement(body, "genesis_sig", bsontype.BinaryGeneric, l.GenesisSig)
	body = bsoncore.AppendArrayElement(body, "ledger", appendLedgerEntries(l.Entries))
	return bsoncore.BuildDocument(nil, body)
}

// DecodeLedger reads the bytes EncodeLedger writes. It checks shapes only; ReplayLedger checks
// the signatures.
func DecodeLedger(raw []byte) (Ledger, error) {
	var l Ledger
	if len(raw) < 5 || int(binary.LittleEndian.Uint32(raw)) != len(raw) {
		return l, trustRefusal("the ledger is %d bytes but its length prefix says otherwise: it is one document with no trailing bytes", len(raw))
	}
	top, err := newStateFields("ledger", bsoncore.Document(raw))
	if err != nil {
		return l, err
	}
	if l.Genesis, err = top.bytes("genesis"); err != nil {
		return l, err
	}
	if l.GenesisSig, err = top.binary("genesis_sig", ed25519.SignatureSize); err != nil {
		return l, err
	}
	if l.Entries, err = top.ledger("ledger"); err != nil {
		return l, err
	}
	return l, top.finish()
}

// ledger reads an array of ledger entries.
func (f *stateFields) ledger(key string) ([]LedgerEntry, error) {
	var entries []LedgerEntry
	err := f.rows(key, bson.TypeEmbeddedDocument, func(_ int, raw []byte) error {
		e, err := readLedgerEntry(raw)
		if err != nil {
			return err
		}
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

// bytes returns a generic-subtype binary of any length, copied.
func (f *stateFields) bytes(key string) ([]byte, error) {
	v, err := f.take(key, bson.TypeBinary)
	if err != nil {
		return nil, err
	}
	if len(v.Data) < 5 || int(binary.LittleEndian.Uint32(v.Data)) != len(v.Data)-5 || v.Data[4] != 0 {
		return nil, stateRefusal("%s field %q is not a generic binary whose length prefix matches its bytes", f.where, key)
	}
	return slices.Clone(v.Data[5:]), nil
}

// TrustTable is the verified result of a replay: the cluster, its anchor, the key of every member
// the ledger establishes, and who votes. Members is sorted by id and Voters is sorted.
type TrustTable struct {
	ClusterID [16]byte
	AnchorKey []byte
	Members   []TrustRow
	Voters    []string
}

// Member returns id's row.
func (t TrustTable) Member(id string) (TrustRow, bool) {
	i, ok := slices.BinarySearchFunc(t.Members, id, func(row TrustRow, id string) int { return cmp.Compare(row.ID, id) })
	if !ok {
		return TrustRow{}, false
	}
	return t.Members[i], true
}

// trustReplay is a trust table while a ledger is replayed: members and voters keyed by id, so an
// entry costs the same whatever its id sorts before. A sorted slice would shift every later member
// for each admission, and a ledger written in descending id order would replay in quadratic time.
type trustReplay struct {
	members map[string]TrustRow
	voters  map[string]struct{}
}

// fold applies entry e, already verified, to the replay. It refuses an entry the state machine
// would have refused: an admission that does not move an existing identity to a higher
// incarnation, a voter that is not a member, a removal of a member that is not there.
func (r *trustReplay) fold(n int, e LedgerEntry) error {
	held, known := r.members[e.Subject()]
	switch e.Kind {
	case LedgerAdmit:
		if !known {
			r.members[e.Row.ID] = e.Row
			return nil
		}
		// The state machine's same-incarnation arm (applyRegisterMember) moves a member's own
		// address under its own key and incarnation, and appends this entry only when the address
		// changes; a replay that refused it would refuse every ledger pushed after a sole member
		// changed its address, and no node could join. The key must be the same and the address
		// must differ: only the address moves, and a repeat of the row is still refused.
		movesOnlyTheAddress := e.Row.Incarnation == held.Incarnation && bytes.Equal(e.Row.PublicKey, held.PublicKey) &&
			e.Row.DataAddr != held.DataAddr
		if movesOnlyTheAddress {
			r.members[e.Row.ID] = e.Row
			return nil
		}
		if e.Row.Incarnation <= held.Incarnation {
			return trustRefusal("ledger entry %d admits %q at incarnation %d, and the entries before it already hold it at incarnation %d: an identity returns only under a higher incarnation", n, e.Row.ID, e.Row.Incarnation, held.Incarnation)
		}
		r.members[e.Row.ID] = e.Row
	case LedgerVoter:
		_, votes := r.voters[e.ID]
		switch {
		case e.Voting && !known:
			return trustRefusal("ledger entry %d makes %q a voter, and no entry before it admits %q", n, e.ID, e.ID)
		case e.Voting && !votes:
			r.voters[e.ID] = struct{}{}
		case !e.Voting && votes:
			delete(r.voters, e.ID)
		}
	default:
		if !known {
			return trustRefusal("ledger entry %d removes %q, and no entry before it admits %q", n, e.ID, e.ID)
		}
		delete(r.members, e.ID)
	}
	return nil
}

// ReplayLedger is the whole of what a node that is pushed a ledger verifies. The genesis record must be
// signed by the anchor whose key id is anchorKeyID; then each entry, in order, must be signed by voters
// the entries before it establish, the rule the state machine applies too. The result is the key of every
// member up to the ledger's end. A ledger that fails anywhere yields nothing.
//
// What it cannot show: that the ledger is complete. A ledger cut short at any entry still
// verifies, so the table may name a member the cluster has since removed. The joiner uses it for
// first contact only; from its first applied entry it reads the committed state.
func ReplayLedger(l Ledger, anchorKeyID string) (TrustTable, error) {
	want, err := transport.ParseFingerprint(anchorKeyID)
	if err != nil {
		return TrustTable{}, trustRefusal("the cluster identity %q is not a key id: %v", anchorKeyID, err)
	}
	record, err := VerifyGenesis(l.Genesis, l.GenesisSig)
	if err != nil {
		return TrustTable{}, err
	}
	if got := KeyID(record.AnchorKey); got != want {
		return TrustTable{}, &Error{Code: CodeClusterMismatch, Message: "the cluster's genesis record is signed by anchor " + got + ", not by " + want + ": this is not the cluster this node was told to join"}
	}
	replay := trustReplay{members: make(map[string]TrustRow, len(record.Founders)), voters: make(map[string]struct{}, len(record.Founders))}
	for _, founder := range record.Founders {
		replay.members[founder.ID] = founder
		replay.voters[founder.ID] = struct{}{}
	}
	keyOf := func(id string) ([]byte, bool) {
		row, ok := replay.members[id]
		return row.PublicKey, ok
	}
	isVoter := func(id string) bool {
		_, votes := replay.voters[id]
		return votes
	}
	for n, e := range l.Entries {
		if err := verifyLedgerEntryAgainst(record.ClusterID, n, e, ledgerVoters{isVoter: isVoter, count: len(replay.voters)}, keyOf); err != nil {
			return TrustTable{}, err
		}
		if err := replay.fold(n, e); err != nil {
			return TrustTable{}, err
		}
	}
	table := TrustTable{ClusterID: record.ClusterID, AnchorKey: record.AnchorKey,
		Members: slices.SortedFunc(maps.Values(replay.members), func(a, b TrustRow) int { return cmp.Compare(a.ID, b.ID) }),
		Voters:  slices.Sorted(maps.Keys(replay.voters))}
	return table, nil
}
