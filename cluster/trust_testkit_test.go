package cluster

import (
	"crypto/ed25519"
	"slices"

	vendorbson "go.mongodb.org/mongo-driver/bson"
	vendorbsoncore "go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// The tests of this package build membership commands by hand, as the documents the appliers
// read. trustSigned completes such a body with the trust fields the test did not write itself: the
// genesis record of a BOOTSTRAP, the joiner's key, and a voter's signature over the ledger entry
// the command appends, made for the state the command is about to meet. Every test member's key is
// trustKey(id), so the completion is the same bytes on every run. A test about the trust fields
// writes them itself, and trustSigned leaves what it finds.

// trustSigner is the voter that signs for the tests: the first voter of st whose committed key is
// its test key.
func trustSigner(st ClusterState) string {
	for _, id := range st.Voters {
		if key, ok := st.MemberKey(id); ok && string(key) == string(trustPublic(id)) {
			return id
		}
	}
	return "n1"
}

func trustSigsFor(st ClusterState, e LedgerEntry) []byte {
	signer := trustSigner(st)
	return LedgerSigsElement([]LedgerSignature{SignLedgerEntry(trustKey(signer), signer, st.ClusterID, len(st.Ledger), e)})
}

// trustGenesis is the genesis fields of a BOOTSTRAP that founds clusterID with the member
// (id, incarnation, addr), signed by the test anchor.
func trustGenesis(clusterID [16]byte, id string, incarnation int64, addr string) []byte {
	record, signature := trustGenesisRecord(clusterID, id, incarnation, addr)
	return append(fsmBin("genesis", record), fsmBin("genesis_sig", signature)...)
}

// trustGenesisRecord is the genesis record of trustGenesis and the test anchor's signature.
func trustGenesisRecord(clusterID [16]byte, id string, incarnation int64, addr string) (record, signature []byte) {
	anchor := trustAnchor()
	record, err := EncodeGenesis(GenesisRecord{ClusterID: clusterID, AnchorKey: anchor.Public().(ed25519.PublicKey), Rule: GenesisRuleVoters,
		Founders: []TrustRow{{ID: id, PublicKey: trustPublic(id), Incarnation: incarnation, DataAddr: addr}}})
	if err != nil {
		// A row the encoder refuses (an over-long id in a bounds test) gets a record that names
		// nothing: the applier refuses the row before it reads the record.
		return []byte{0}, make([]byte, ed25519.SignatureSize)
	}
	return record, SignGenesis(anchor, record)
}

func trustSigned(st ClusterState, kind byte, body []byte) []byte {
	doc := vendorbsoncore.Document(body)
	if doc.Validate() != nil {
		return body
	}
	text := func(d vendorbsoncore.Document, key string) string {
		if v, err := d.LookupErr(key); err == nil && v.Type == vendorbson.TypeString {
			return v.StringValue()
		}
		return ""
	}
	number := func(d vendorbsoncore.Document, key string) int64 {
		if v, err := d.LookupErr(key); err == nil && v.Type == vendorbson.TypeInt64 {
			return v.Int64()
		}
		return 0
	}
	// has reports a field the test wrote a value into: the production builders, called with no
	// signatures, write the trust fields empty, and an empty one is completed like a missing one.
	has := func(key string) bool {
		v, err := doc.LookupErr(key)
		if err != nil {
			return false
		}
		switch v.Type {
		case vendorbson.TypeBinary:
			_, payload := v.Binary()
			return len(payload) > 0
		case vendorbson.TypeArray:
			values, _ := v.Array().Values()
			return len(values) > 0
		}
		return true
	}
	with := func(extra ...[]byte) []byte {
		var elems []byte
		parts, _ := doc.Elements()
		for _, part := range parts {
			if key := part.Key(); (key == "genesis" || key == "genesis_sig" || key == "public_key" || key == "sigs") && !has(key) {
				continue
			}
			elems = append(elems, part...)
		}
		for _, e := range extra {
			elems = append(elems, e...)
		}
		return vendorbsoncore.BuildDocument(nil, elems)
	}
	id := text(doc, "id")
	switch kind {
	case CommandBootstrap:
		self, err := doc.LookupErr("self")
		rawID, idErr := doc.LookupErr("cluster_id")
		if has("genesis") || err != nil || self.Type != vendorbson.TypeEmbeddedDocument || idErr != nil || rawID.Type != vendorbson.TypeBinary {
			return body
		}
		_, idBytes := rawID.Binary()
		var clusterID [16]byte
		copy(clusterID[:], idBytes)
		return with(trustGenesis(clusterID, text(self.Document(), "id"), number(self.Document(), "incarnation"), text(self.Document(), "data_addr")))
	case CommandRegisterMember:
		key := trustPublic(id)
		var extra [][]byte
		if v, err := doc.LookupErr("public_key"); err == nil && v.Type == vendorbson.TypeBinary && has("public_key") {
			_, key = v.Binary()
		} else {
			extra = append(extra, fsmBin("public_key", key))
		}
		if !has("sigs") {
			extra = append(extra, trustSigsFor(st, LedgerEntry{Kind: LedgerAdmit, Row: TrustRow{ID: id, PublicKey: key, Incarnation: number(doc, "incarnation"), DataAddr: text(doc, "data_addr")}}))
		}
		return with(extra...)
	case CommandSetVoters:
		if has("sigs") {
			return body
		}
		voting, err := doc.LookupErr("voting")
		if err != nil || voting.Type != vendorbson.TypeBoolean {
			return body
		}
		return with(trustSigsFor(st, LedgerEntry{Kind: LedgerVoter, ID: id, Voting: voting.Boolean()}))
	case CommandSetMemberState:
		if text(doc, "state") == MemberRemoved.String() {
			if has("sigs") {
				return body
			}
			return with(trustSigsFor(st, LedgerEntry{Kind: LedgerRemove, ID: id}))
		}
		at, known := st.memberIndex(id)
		if !known || !has("incarnation") || has("public_key") || number(doc, "incarnation") == st.Members[at].Incarnation {
			return body
		}
		row := TrustRow{ID: id, PublicKey: trustPublic(id), Incarnation: number(doc, "incarnation"), DataAddr: st.Members[at].DataAddr}
		return with(fsmBin("public_key", row.PublicKey), trustSigsFor(st, LedgerEntry{Kind: LedgerAdmit, Row: row}))
	}
	return body
}

// proposeRemoval commits the removal of id as the statement does, minus the Raft library
// configuration: the vote off if it has one, down if it is not yet, then removed. The row stays.
func proposeRemoval(r *Raft, id string) (Result, error) {
	var res Result
	propose := func(kind byte, body []byte) error {
		var err error
		res, err = r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(r.State().StateSeq), Body: trustSigned(r.State(), kind, body)})
		return err
	}
	if slices.Contains(r.State().Voters, id) {
		if err := propose(CommandSetVoters, SetVotersBody(id, false, nil)); err != nil {
			return res, err
		}
	}
	st := r.State()
	if at, ok := st.memberIndex(id); ok && st.Members[at].State == MemberActive {
		if err := propose(CommandSetMemberState, fsmSetMemberStateBody(id, "down")); err != nil {
			return res, err
		}
	}
	err := propose(CommandSetMemberState, fsmSetMemberStateBody(id, "removed"))
	return res, err
}

// proposeCompleted is Raft.propose for a hand-built membership body, completed by trustSigned
// against the state r has applied.
func proposeCompleted(r *Raft, kind byte, body []byte) (Result, error) {
	return r.propose(kind, trustSigned(r.State(), kind, body))
}
