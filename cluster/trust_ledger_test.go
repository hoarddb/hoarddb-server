package cluster

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// trustKey is the deterministic node key of a test member: the same id gives the same key in every
// test of this package, so a golden that hashes a signed state is stable.
func trustKey(id string) ed25519.PrivateKey {
	seed := sha256.Sum256([]byte("hoarddb test node key " + id))
	return ed25519.NewKeyFromSeed(seed[:])
}

func trustPublic(id string) []byte {
	return []byte(trustKey(id).Public().(ed25519.PublicKey))
}

// trustAnchor is the deterministic anchor key of the test clusters.
func trustAnchor() ed25519.PrivateKey { return trustKey("\x00anchor") }

func trustRow(id string, incarnation int64) TrustRow {
	return TrustRow{ID: id, PublicKey: trustPublic(id), Incarnation: incarnation, DataAddr: id + ":1"}
}

// ledgerBuilder writes a ledger the way a cluster does: each entry signed, at its position, by
// the voters named.
type ledgerBuilder struct {
	t         *testing.T
	clusterID [16]byte
	ledger    Ledger
}

func newLedgerBuilder(t *testing.T, founder string) *ledgerBuilder {
	t.Helper()
	b := &ledgerBuilder{t: t, clusterID: [16]byte{0xC1, 0x05, 0x7E}}
	anchor := trustAnchor()
	record, err := EncodeGenesis(GenesisRecord{ClusterID: b.clusterID, AnchorKey: anchor.Public().(ed25519.PublicKey), Rule: GenesisRuleVoters, Founders: []TrustRow{trustRow(founder, 1)}})
	if err != nil {
		t.Fatalf("encoding the genesis record: %v", err)
	}
	b.ledger = Ledger{Genesis: record, GenesisSig: SignGenesis(anchor, record)}
	return b
}

func (b *ledgerBuilder) add(e LedgerEntry, signers ...string) *ledgerBuilder {
	slices.Sort(signers)
	for _, signer := range signers {
		e.Signatures = append(e.Signatures, SignLedgerEntry(trustKey(signer), signer, b.clusterID, len(b.ledger.Entries), e))
	}
	b.ledger.Entries = append(b.ledger.Entries, e)
	return b
}

func (b *ledgerBuilder) admit(id string, incarnation int64, signers ...string) *ledgerBuilder {
	return b.add(LedgerEntry{Kind: LedgerAdmit, Row: trustRow(id, incarnation)}, signers...)
}

func (b *ledgerBuilder) voter(id string, voting bool, signers ...string) *ledgerBuilder {
	return b.add(LedgerEntry{Kind: LedgerVoter, ID: id, Voting: voting}, signers...)
}

func anchorKeyID() string { return KeyID(trustAnchor().Public().(ed25519.PublicKey)) }

// threeVoters is the ledger of a cluster grown the ordinary way: n1 founds, n2 and n3 are admitted
// and promoted.
func threeVoters(t *testing.T) *ledgerBuilder {
	return newLedgerBuilder(t, "n1").admit("n2", 1, "n1").voter("n2", true, "n1").admit("n3", 1, "n2").voter("n3", true, "n1")
}

func TestALedgerReplaysToTheKeysItEstablishes(t *testing.T) {
	b := threeVoters(t).admit("n4", 1, "n3").admit("n2", 2, "n1").add(LedgerEntry{Kind: LedgerRemove, ID: "n4"}, "n2").voter("n3", false, "n3")
	// Through the bytes a member sends, not the struct: the joiner reads the wire form.
	decoded, err := DecodeLedger(EncodeLedger(b.ledger))
	if err != nil {
		t.Fatalf("decoding the ledger: %v", err)
	}
	table, err := ReplayLedger(decoded, anchorKeyID())
	if err != nil {
		t.Fatalf("replaying a ledger a cluster wrote: %v", err)
	}
	if table.ClusterID != b.clusterID {
		t.Errorf("cluster id %x, want %x", table.ClusterID, b.clusterID)
	}
	want := []TrustRow{trustRow("n1", 1), trustRow("n2", 2), trustRow("n3", 1)}
	if !slices.EqualFunc(table.Members, want, TrustRow.equal) {
		t.Errorf("members %+v, want %+v", table.Members, want)
	}
	if !slices.Equal(table.Voters, []string{"n1", "n2"}) {
		t.Errorf("voters %v, want [n1 n2]", table.Voters)
	}
	if row, ok := table.Member("n2"); !ok || row.KeyID() != KeyID(trustPublic("n2")) {
		t.Errorf("n2's row %+v (found %v), want its key %s", row, ok, KeyID(trustPublic("n2")))
	}
	if _, ok := table.Member("n4"); ok {
		t.Error("n4 was removed and is still in the table")
	}
}

// TestAJoinerRefusesAnUnanchoredCluster: the one fact a joiner holds is the anchor's key id, and a
// ledger whose genesis record that key did not sign yields no table at all, however well formed the
// rest is.
func TestAJoinerRefusesAnUnanchoredCluster(t *testing.T) {
	genuine := threeVoters(t).ledger
	other := trustKey("\x00another anchor")

	t.Run("another cluster's anchor", func(t *testing.T) {
		table, err := ReplayLedger(genuine, KeyID(other.Public().(ed25519.PublicKey)))
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Code != CodeClusterMismatch {
			t.Fatalf("a ledger anchored by another key replayed with %v, want CLUSTER_MISMATCH", err)
		}
		if !strings.Contains(refusal.Message, anchorKeyID()) {
			t.Errorf("the refusal %q does not name the anchor the cluster has, %s", refusal.Message, anchorKeyID())
		}
		if len(table.Members) != 0 {
			t.Errorf("a refused ledger still yielded %d members", len(table.Members))
		}
	})

	t.Run("a genesis record re-signed by a stranger and presented under the real key id", func(t *testing.T) {
		forged := genuine
		forged.GenesisSig = SignGenesis(other, genuine.Genesis)
		if _, err := ReplayLedger(forged, anchorKeyID()); err == nil {
			t.Fatal("a genesis record the anchor did not sign replayed without a refusal")
		}
	})

	t.Run("a genesis record that names the stranger as anchor", func(t *testing.T) {
		record, err := DecodeGenesis(genuine.Genesis)
		if err != nil {
			t.Fatal(err)
		}
		record.AnchorKey = other.Public().(ed25519.PublicKey)
		raw, err := EncodeGenesis(record)
		if err != nil {
			t.Fatal(err)
		}
		forged := Ledger{Genesis: raw, GenesisSig: SignGenesis(other, raw), Entries: genuine.Entries}
		if _, err := ReplayLedger(forged, anchorKeyID()); err == nil {
			t.Fatal("a self-consistent genesis record under another anchor replayed under the real key id")
		}
	})

	t.Run("a genesis record changed after it was signed", func(t *testing.T) {
		record, err := DecodeGenesis(genuine.Genesis)
		if err != nil {
			t.Fatal(err)
		}
		record.Founders[0].PublicKey = trustPublic("intruder")
		raw, err := EncodeGenesis(record)
		if err != nil {
			t.Fatal(err)
		}
		forged := Ledger{Genesis: raw, GenesisSig: genuine.GenesisSig, Entries: genuine.Entries}
		if _, err := ReplayLedger(forged, anchorKeyID()); err == nil {
			t.Fatal("a genesis record with another founder key replayed under the old signature")
		}
	})

	t.Run("a cluster identity that is not a key id", func(t *testing.T) {
		if _, err := ReplayLedger(genuine, "node-a"); err == nil {
			t.Fatal("a cluster identity that is not SHA256:<hex> was accepted")
		}
	})
}

// TestAJoinerRefusesADiscontinuousLedger: each entry is checked against the voters the entries
// before it establish, and the replay is only as strong as that check. Every case is a ledger an
// attacker could assemble from genuine signatures or from a key that is not a voter's.
func TestAJoinerRefusesADiscontinuousLedger(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T) Ledger
		want  string
	}{
		{"the second row is signed by a voter the first does not establish", func(t *testing.T) Ledger {
			// n2 is admitted by the founder and never made a voter; it then admits n3.
			return newLedgerBuilder(t, "n1").admit("n2", 1, "n1").admit("n3", 1, "n2").ledger
		}, "do not make a voter"},
		{"a row signed by a key outside the cluster", func(t *testing.T) Ledger {
			return newLedgerBuilder(t, "n1").admit("n2", 1, "intruder").ledger
		}, "do not make a voter"},
		{"a row signed under a voter's name with another key", func(t *testing.T) Ledger {
			b := newLedgerBuilder(t, "n1")
			entry := LedgerEntry{Kind: LedgerAdmit, Row: trustRow("n2", 1)}
			entry.Signatures = []LedgerSignature{SignLedgerEntry(trustKey("intruder"), "n1", b.clusterID, 0, entry)}
			b.ledger.Entries = append(b.ledger.Entries, entry)
			return b.ledger
		}, "does not verify"},
		{"a voter that was demoted signs a later row", func(t *testing.T) Ledger {
			return threeVoters(t).voter("n3", false, "n1").admit("n4", 1, "n3").ledger
		}, "do not make a voter"},
		{"a genuine row moved to another position", func(t *testing.T) Ledger {
			l := threeVoters(t).admit("n4", 1, "n1").admit("n5", 1, "n1").ledger
			last := len(l.Entries) - 1
			l.Entries[last], l.Entries[last-1] = l.Entries[last-1], l.Entries[last]
			return l
		}, "does not verify"},
		{"a row dropped from the middle", func(t *testing.T) Ledger {
			l := threeVoters(t).admit("n4", 1, "n1").admit("n5", 1, "n1").ledger
			l.Entries = slices.Delete(l.Entries, 4, 5)
			return l
		}, "does not verify"},
		{"a genuine row's address changed after it was signed", func(t *testing.T) Ledger {
			l := threeVoters(t).ledger
			l.Entries[2].Row.DataAddr = "intruder:1"
			return l
		}, "does not verify"},
		{"a genuine row's key changed after it was signed", func(t *testing.T) Ledger {
			l := threeVoters(t).ledger
			l.Entries[2].Row.PublicKey = trustPublic("intruder")
			return l
		}, "does not verify"},
		{"a row lifted from another cluster's ledger", func(t *testing.T) Ledger {
			b := threeVoters(t)
			foreign := LedgerEntry{Kind: LedgerAdmit, Row: trustRow("n4", 1)}
			foreign.Signatures = []LedgerSignature{SignLedgerEntry(trustKey("n1"), "n1", [16]byte{0xFF}, len(b.ledger.Entries), foreign)}
			b.ledger.Entries = append(b.ledger.Entries, foreign)
			return b.ledger
		}, "does not verify"},
		{"an identity re-admitted at the incarnation it already holds", func(t *testing.T) Ledger {
			return threeVoters(t).admit("n2", 1, "n1").ledger
		}, "higher incarnation"},
		{"a voter no row admits", func(t *testing.T) Ledger {
			return newLedgerBuilder(t, "n1").voter("ghost", true, "n1").ledger
		}, "no entry before it admits"},
		{"a row with no signature", func(t *testing.T) Ledger {
			return newLedgerBuilder(t, "n1").admit("n2", 1).ledger
		}, "carries 0 signatures"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, err := ReplayLedger(tc.build(t), anchorKeyID())
			if err == nil {
				t.Fatalf("the ledger replayed to %d members; it must be refused", len(table.Members))
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("refused with %q, want the refusal that says %q", err, tc.want)
			}
			if len(table.Members) != 0 || len(table.Voters) != 0 {
				t.Errorf("a refused ledger still yielded a table: %+v", table)
			}
		})
	}
}

func TestTheGenesisRecordHasOneSpelling(t *testing.T) {
	genuine := newLedgerBuilder(t, "n1").ledger
	record, err := VerifyGenesis(genuine.Genesis, genuine.GenesisSig)
	if err != nil {
		t.Fatalf("verifying a genesis record its anchor signed: %v", err)
	}
	if record.Rule != GenesisRuleVoters || len(record.Founders) != 1 || !record.Founders[0].equal(trustRow("n1", 1)) {
		t.Errorf("genesis record %+v does not name the founder and the rule", record)
	}
	again, err := EncodeGenesis(record)
	if err != nil || !bytes.Equal(again, genuine.Genesis) {
		t.Errorf("a decoded genesis record re-encodes to other bytes (%v)", err)
	}
	if _, err := DecodeGenesis(append(slices.Clone(genuine.Genesis), 0)); err == nil {
		t.Error("a genesis record with a trailing byte decoded")
	}
	record.Rule = 2
	if _, err := EncodeGenesis(record); err == nil {
		t.Error("a genesis record with an authority rule this build does not know encoded")
	}
}

func TestALedgerSurvivesItsWireForm(t *testing.T) {
	l := threeVoters(t).add(LedgerEntry{Kind: LedgerRemove, ID: "n3"}, "n1", "n2").ledger
	raw := EncodeLedger(l)
	decoded, err := DecodeLedger(raw)
	if err != nil {
		t.Fatalf("decoding a ledger: %v", err)
	}
	if !bytes.Equal(EncodeLedger(decoded), raw) {
		t.Error("a decoded ledger re-encodes to other bytes")
	}
	for cut := 0; cut < len(raw); cut += 7 {
		if _, err := DecodeLedger(raw[:cut]); err == nil {
			t.Fatalf("a ledger cut to %d of %d bytes decoded", cut, len(raw))
		}
	}
}

func TestAKeyIDIsTheTransportsFingerprint(t *testing.T) {
	key := trustPublic("n1")
	if got, want := KeyID(key), transport.Fingerprint(ed25519.PublicKey(key)); got != want {
		t.Fatalf("KeyID is %s and the transport prints %s for the same key: an operator would compare two forms", got, want)
	}
}

// TestNoMemberSignsItsOwnVote: [a member that is not a voter signs no
// ledger entry, its own vote included; a voter in force signs every vote]. Red while a member may
// record its own vote.
func TestNoMemberSignsItsOwnVote(t *testing.T) {
	admitted := func(t *testing.T) *ledgerBuilder {
		return newLedgerBuilder(t, "n1").admit("n2", 1, "n1").admit("n3", 1, "n1")
	}
	if _, err := ReplayLedger(admitted(t).voter("n2", true, "n1").admit("n4", 1, "n2").ledger, anchorKeyID()); err != nil {
		t.Fatalf("a vote signed by a voter in force, then an admission by the new voter, was refused: %v", err)
	}
	for name, l := range map[string]Ledger{
		"its own vote":                   admitted(t).voter("n2", true, "n2").ledger,
		"another member's vote":          admitted(t).voter("n3", true, "n2").ledger,
		"its own demotion":               admitted(t).voter("n2", false, "n2").ledger,
		"an admission":                   admitted(t).admit("n4", 1, "n2").ledger,
		"a vote for a node not a member": newLedgerBuilder(t, "n1").voter("n9", true, "n9").ledger,
	} {
		if _, err := ReplayLedger(l, anchorKeyID()); err == nil {
			t.Errorf("a member that is not a voter signed %s and the ledger replayed", name)
		}
	}
}

// TestNoApplierSignsOrMintsAKey: an apply verifies signatures and never makes one. Signing is
// deterministic, but a key is read from the node's disk and minted from the random source, and an
// applier that reached either would make ApplyCommand depend on more than the state and the
// command. The files are the appliers' and the helpers they call.
func TestNoApplierSignsOrMintsAKey(t *testing.T) {
	for _, file := range []string{"fsm.go", "fsm_users.go", "trust_state.go", "state.go", "memberstate.go"} {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, forbidden := range []string{"ed25519.Sign(", "ed25519.GenerateKey(", "ed25519.NewKeyFromSeed(", "ed25519.PrivateKey", "SignLedgerEntry(", "SignGenesis("} {
			if strings.Contains(string(source), forbidden) {
				t.Errorf("%s calls %s: an applier verifies and never signs or holds a private key", file, forbidden)
			}
		}
	}
}

// TestReplayTakesASameIncarnationAdmissionOnlyForTheSameKeyAtANewAddress pins the three conditions
// of the arm of TrustTable.fold that follows a member's own address change. Every entry is signed
// correctly by the founder, so the signature rule never answers for the fold: (a) another key at the
// same incarnation is refused, (b) the same row again is refused, (c) the same key at a new address
// is taken and the row follows.
func TestReplayTakesASameIncarnationAdmissionOnlyForTheSameKeyAtANewAddress(t *testing.T) {
	moved := func(edit func(*TrustRow)) *ledgerBuilder {
		row := trustRow("n1", 1)
		edit(&row)
		return newLedgerBuilder(t, "n1").add(LedgerEntry{Kind: LedgerAdmit, Row: row}, "n1")
	}
	t.Run("another key at the same incarnation is refused", func(t *testing.T) {
		b := moved(func(r *TrustRow) { r.PublicKey, r.DataAddr = trustPublic("intruder"), "n1:2" })
		if _, err := ReplayLedger(b.ledger, anchorKeyID()); err == nil || !strings.Contains(err.Error(), "higher incarnation") {
			t.Fatalf("replay gave %v, want the higher-incarnation refusal", err)
		}
	})
	t.Run("the same row again is refused", func(t *testing.T) {
		b := moved(func(*TrustRow) {})
		if _, err := ReplayLedger(b.ledger, anchorKeyID()); err == nil || !strings.Contains(err.Error(), "higher incarnation") {
			t.Fatalf("replay gave %v, want the higher-incarnation refusal", err)
		}
	})
	t.Run("the same key at a new address is taken", func(t *testing.T) {
		b := moved(func(r *TrustRow) { r.DataAddr = "n1:2" })
		table, err := ReplayLedger(b.ledger, anchorKeyID())
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		if row, ok := table.Member("n1"); !ok || row.DataAddr != "n1:2" || row.Incarnation != 1 {
			t.Fatalf("row is %+v (found %v), want n1 at n1:2, incarnation 1", row, ok)
		}
	})
}

// descendingAdmits is a ledger founded by "a" whose n admissions name ids in descending order,
// each signed by the founder, so every admission sorts before every member admitted earlier.
func descendingAdmits(t *testing.T, n int) Ledger {
	t.Helper()
	b := newLedgerBuilder(t, "a")
	for i := range n {
		id := fmt.Sprintf("m%07d", n-i)
		b.add(LedgerEntry{Kind: LedgerAdmit, Row: TrustRow{ID: id, PublicKey: trustPublic("a"), Incarnation: 1, DataAddr: id + ":1"}}, "a")
	}
	return b.ledger
}

// TestAuditFix05CReplayCostGrowsInProportionToTheLedger: replaying a ledger costs about the same
// per entry whatever order its entries name members in, so a ledger eight times longer takes
// about eight times as long, not sixty-four.
func TestAuditFix05CReplayCostGrowsInProportionToTheLedger(t *testing.T) {
	if testing.Short() {
		t.Skip("times two replays of tens of thousands of entries")
	}
	const small, large = 4_000, 32_000
	took := func(ledger Ledger) time.Duration {
		fastest := time.Duration(math.MaxInt64)
		for range 2 {
			start := time.Now()
			if _, err := ReplayLedger(ledger, anchorKeyID()); err != nil {
				t.Fatalf("replaying %d entries: %v", len(ledger.Entries), err)
			}
			fastest = min(fastest, time.Since(start))
		}
		return fastest
	}
	short, long := took(descendingAdmits(t, small)), took(descendingAdmits(t, large))
	t.Logf("%d entries %v, %d entries %v", small, short, large, long)
	if ratio := float64(long) / float64(short); ratio > 16 {
		t.Fatalf("replaying %d entries took %v and %d took %v, %.1f times as long for %d times the entries: the replay does more than a fixed amount of work per entry",
			small, short, large, long, ratio, large/small)
	}
}
