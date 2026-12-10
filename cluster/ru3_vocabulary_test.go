package cluster

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// RU-3 acceptance tests in this package; each test names the mutation it must catch. They pin the
// feature refusal, the vocabulary gate a node applies before it writes or applies an item above the
// cluster version, and the two paths the gate sits on: the dry run of a proposal and the applier of
// a committed entry. The levels are the build's own and the one below it, so the arithmetic does not
// depend on the number the build is at.

const (
	// ru3Version is the cluster version the cluster's state is at in the tests that judge the item
	// against the state: one below this build's level, the shape a node of the next release sees
	// while it runs in a cluster of this one. The appliers take the version from the state, never
	// from the build, so a test may set it; the guard below pins that no release produces it.
	ru3Version = StateLevel - 1
	// ru3Item is the level that carries the item a test puts in the table: this build's own level,
	// which a cluster at ru3Version has not been finalized to yet.
	ru3Item = StateLevel
	// ru3Next is the level above the build's, for the tests whose state is at the build's own
	// version (the Raft rig bootstraps at its Max).
	ru3Next = StateLevel + 1
)

// ru3Levels is the range of a build that has rolled into a cluster at ru3Version: it can run the
// item's level and writes the cluster's.
func ru3Levels() StateRange { return StateRange{Min: ru3Version, Max: ru3Item, Writes: ru3Version} }

// ru3Vocabulary replaces the build's vocabulary table for one test and restores it afterwards. The
// table a node judges with is a constant of the build; a test is the only writer, so the swap must
// be undone even when the test fails. Precondition: no test in package cluster or cluster/wire calls
// t.Parallel() (grepped). The swap is a package variable, so a parallel test in either package would
// read another test's table and make this file flaky.
func ru3Vocabulary(t *testing.T, table vocabulary) {
	t.Helper()
	before := vocabularyLevels
	vocabularyLevels = table
	t.Cleanup(func() { vocabularyLevels = before })
}

// ru3Refusal returns the refusal err carries, or fails. Every gate answers with the cluster's own
// error type, never with a bare error a caller cannot classify.
func ru3Refusal(t *testing.T, err error) *Error {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) {
		t.Fatalf("want a *cluster.Error, got %v", err)
	}
	return refusal
}

// ru3State is a one-member cluster whose state is at version.
func ru3State(t *testing.T, version uint8) ClusterState {
	t.Helper()
	var st ClusterState
	cvApply(t, &st, ru3Levels(), CommandBootstrap, BootstrapBody(stateClusterID(), Member{ID: "n1", Incarnation: 1, DataAddr: "n1:1"}, version, nil, nil))
	return st
}

// TestRequireFeatureRefusesWhatTheClusterVersionDoesNotCarry pins the refusal text (the release-2
// sentence of cluster-version spec 7.5, which quotes 'status upgrade' and 'finalize to <L>'), the code a caller classifies, and both ends of the rule: a
// feature is carried by the level that introduces it, and a zero feature is carried by every
// version. Against: comparing with >= (a feature is off at the level that carries it), and a
// sentence that names no version to finalize to.
func TestRequireFeatureRefusesWhatTheClusterVersionDoesNotCarry(t *testing.T) {
	next := Feature{Name: "declaring a bucket field of the next release", Level: ru3Next}
	want := fmt.Sprintf("declaring a bucket field of the next release needs cluster version %d, and this cluster runs version %d, so it is off. "+
		"Every member must run a build that supports version %d ('status upgrade' shows which do); then run 'finalize to %d'.",
		ru3Next, ru3Version, ru3Next, ru3Next)

	err := RequireFeature(ru3Version, next)
	if err == nil {
		t.Fatalf("a feature of version %d was carried by a cluster at %d", ru3Next, ru3Version)
	}
	if refusal := ru3Refusal(t, err); refusal.Code != CodeInvalidArgument {
		t.Errorf("the refusal carries %s, want %s", refusal.Code, CodeInvalidArgument)
	}
	if got := err.Error(); got != want {
		t.Errorf("the refusal reads\n  %s\nwant\n  %s", got, want)
	}
	for _, statement := range []string{"'status upgrade'", fmt.Sprintf("'finalize to %d'", ru3Next)} {
		if !strings.Contains(want, statement) {
			t.Errorf("the refusal does not quote the statement %s", statement)
		}
	}

	for _, tc := range []struct {
		name   string
		have   uint8
		need   Feature
		refuse bool
	}{
		{"the version that carries it", ru3Next, next, false},
		{"above that version", ru3Next + 1, next, false},
		{"an item of this release", StateLevel, Feature{Name: "changing a setting", Level: StateLevel}, false},
		{"no feature at all", StateLevel, Feature{}, false},
		{"no applied version yet", 0, next, true},
		{"one version short", ru3Next - 1, next, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := RequireFeature(tc.have, tc.need)
			if (got != nil) != tc.refuse {
				t.Fatalf("RequireFeature(%d, %+v) = %v, want refused %v", tc.have, tc.need, got, tc.refuse)
			}
		})
	}
}

// TestTheVocabularyGateRefusesACommandKindAboveTheClusterVersion pins the kind half of the gate and
// that a refusal changes nothing: the state's bytes are the same before and after, because the
// applier refuses before it replaces the state it built. At the level that carries the kind the same
// command applies. Against: judging the item at the build's own range (levels.Max) or at its
// StateLevel instead of the state's cluster version, both of which apply it here, and a gate that
// runs after the applier has changed the state.
func TestTheVocabularyGateRefusesACommandKindAboveTheClusterVersion(t *testing.T) {
	body := fsmDoc(fsmStr("key", "stale_reads"), fsmBool("value", true))
	ru3Vocabulary(t, vocabulary{{Kind: CommandSetSetting}: {Name: "changing a setting", Level: ru3Item}})

	st := ru3State(t, ru3Version)
	before := fsmEncoded(t, st)
	_, err := cvTry(&st, ru3Levels(), CommandSetSetting, body)
	if err == nil {
		t.Fatalf("a command kind of version %d applied on a cluster at %d", ru3Item, ru3Version)
	}
	if want := fmt.Sprintf("changing a setting needs cluster version %d", ru3Item); !strings.Contains(err.Error(), want) {
		t.Errorf("the refusal %q does not say %q", err, want)
	}
	if after := fsmEncoded(t, st); !bytes.Equal(before, after) {
		t.Error("the refused command changed the state")
	}

	next := ru3State(t, ru3Item)
	cvApply(t, &next, ru3Levels(), CommandSetSetting, body)
	if !next.Settings.StaleReads {
		t.Errorf("at version %d the same command did not change the setting", ru3Item)
	}
}

// TestTheVocabularyGateJudgesAFieldByItsPath pins the field half: a field is judged by its path, so
// a field of a nested document (BOOTSTRAP's self.client_addr, which the vocabulary golden records as
// "self.client_addr") is judged too, and only when the command carries it. Against: a gate that
// judges the bare field name (the row is never found and the nested field is written), one that
// judges only the top-level fields of the command body, and one that refuses a kind whenever the
// table has a row for it (a bootstrap that carries no client address would stop, and once a release
// adds a row for a field a command may omit, membership changes stop on every member below it).
func TestTheVocabularyGateJudgesAFieldByItsPath(t *testing.T) {
	t.Run("a top-level field", func(t *testing.T) {
		body := fsmDoc(fsmStr("key", "stale_reads"), fsmBool("value", true))
		ru3Vocabulary(t, vocabulary{{Kind: CommandSetSetting, Path: "value"}: {Name: "the value of a setting", Level: ru3Item}})
		st := ru3State(t, ru3Version)
		if _, err := cvTry(&st, ru3Levels(), CommandSetSetting, body); err == nil {
			t.Fatalf("the field value of version %d was written on a cluster at %d", ru3Item, ru3Version)
		}
		next := ru3State(t, ru3Item)
		cvApply(t, &next, ru3Levels(), CommandSetSetting, body)
		if !next.Settings.StaleReads {
			t.Error("at the version that carries the field the command did not apply")
		}
	})

	t.Run("a nested field", func(t *testing.T) {
		const name = "a member's client address"
		ru3Vocabulary(t, vocabulary{{Kind: CommandBootstrap, Path: "self.client_addr"}: {Name: name, Level: ru3Item}})
		boot := func(version uint8, clientAddr string, carriesAddr bool) []byte {
			id := stateClusterID()
			self := fsmDoc(fsmStr("id", "n1"), fsmI64("incarnation", 1), fsmStr("data_addr", "n1:1"))
			if carriesAddr {
				self = fsmDoc(fsmStr("id", "n1"), fsmI64("incarnation", 1), fsmStr("data_addr", "n1:1"), fsmStr("client_addr", clientAddr))
			}
			return fsmDoc(fsmBin("cluster_id", id[:]), fsmI32("cluster_version", int32(version)), bsoncore.AppendDocumentElement(nil, "self", self))
		}
		var refused ClusterState
		if _, err := cvTry(&refused, ru3Levels(), CommandBootstrap, boot(ru3Version, "n1:2", true)); err == nil {
			t.Fatalf("the nested field self.client_addr of version %d was written on a cluster at %d", ru3Item, ru3Version)
		} else if !strings.Contains(err.Error(), name) {
			t.Fatalf("the refusal %q does not name the item %q: the gate did not judge the nested field", err, name)
		}

		// The same bootstrap without the field applies at the same version: a row judges the field
		// only when the command carries it.
		var bare ClusterState
		cvApply(t, &bare, ru3Levels(), CommandBootstrap, boot(ru3Version, "", false))
		if len(bare.Members) != 1 || bare.Members[0].ClientAddr != "" {
			t.Fatalf("a bootstrap that carries no client address wrote members %+v on a cluster at %d", bare.Members, ru3Version)
		}

		var next ClusterState
		cvApply(t, &next, ru3Levels(), CommandBootstrap, boot(ru3Item, "n1:2", true))
		if len(next.Members) != 1 || next.Members[0].ClientAddr != "n1:2" {
			t.Fatalf("at version %d the bootstrap wrote members %+v, want n1 with client address n1:2", ru3Item, next.Members)
		}
	})
}

// TestTheVocabularyGateJudgesADomainValue pins the value half: the item is a value a command
// accepts, not the field that carries it, so the word that was always there still applies while the
// word the version introduces is refused. Against: a gate that refuses the field storage itself
// (storage: disk is refused too, and the disk create below fails), and one that judges no value at
// all (memory is accepted).
func TestTheVocabularyGateJudgesADomainValue(t *testing.T) {
	ru3Vocabulary(t, vocabulary{{Kind: CommandCreateDatabase, Path: "storage", Value: "memory"}: {Name: "a memory database", Level: ru3Item}})
	create := func(st ClusterState, name, storage string) []byte {
		return fsmDoc(fsmStr("name", name), fsmI64("id", st.NextDatabaseID), fsmI32("rf", 1), fsmI64("schema_version", 1), fsmStr("storage", storage))
	}

	st := ru3State(t, ru3Version)
	if _, err := cvTry(&st, ru3Levels(), CommandCreateDatabase, create(st, "cache", "memory")); err == nil {
		t.Fatalf("the value memory of version %d was accepted on a cluster at %d", ru3Item, ru3Version)
	}
	cvApply(t, &st, ru3Levels(), CommandCreateDatabase, create(st, "logs", "disk"))
	if len(st.Databases) != 1 || st.Databases[0].Storage != StorageDisk {
		t.Fatalf("storage: disk no longer applies: databases %+v", st.Databases)
	}

	next := ru3State(t, ru3Item)
	cvApply(t, &next, ru3Levels(), CommandCreateDatabase, create(next, "cache", "memory"))
	if len(next.Databases) != 1 || next.Databases[0].Storage != StorageMemory {
		t.Fatalf("at version %d the value memory did not apply: databases %+v", ru3Item, next.Databases)
	}
}

// TestTheVocabularyGateJudgesAFieldOfAnArrayOfDocuments pins the walk through an array of documents:
// "sigs[].signer" is the form the vocabulary golden records for three kinds (state-vocabulary.txt),
// and the other nested leg is a single embedded document, so a walk that stops at a document array
// passes every other test in this file. The item is above the state's version, so the gate must
// refuse it and say which item it refused; at the level that carries it the same body is not refused
// for vocabulary. The assertion is on the item's name and not merely on an error, because the
// applier refuses this body on its own account too (the ledger's signatures), which is how a walk
// that never looked at the array would pass an err != nil test. Against: no descent into an array of
// documents (the field is never judged and an item above the cluster's version reaches the applier).
func TestTheVocabularyGateJudgesAFieldOfAnArrayOfDocuments(t *testing.T) {
	const name = "a member's signature"
	ru3Vocabulary(t, vocabulary{{Kind: CommandSetMemberState, Path: "sigs[].signer"}: {Name: name, Level: ru3Item}})
	// The resumed-replace shape, the one branch of SET_MEMBER_STATE that reads sigs.
	sig := fsmDoc(fsmStr("signer", "n1"), fsmBin("sig", make([]byte, ed25519.SignatureSize)))
	body := fsmDoc(
		fsmStr("id", "n3"), fsmStr("state", "joining"), fsmI64("incarnation", 2),
		fsmBool("clear_bits", true), fsmStr("expect_state", "joining"),
		bsoncore.AppendArrayElement(nil, "sigs", bsoncore.BuildDocument(nil, bsoncore.AppendDocumentElement(nil, "0", sig))),
	)
	apply := func(st *ClusterState) error {
		_, err := st.applyCommandWith(Command{Version: CommandVersion, Kind: CommandSetMemberState, BaseSeq: uint64(st.StateSeq), Body: body}, nil, ru3Levels())
		return err
	}

	below := ru3State(t, ru3Version)
	err := apply(&below)
	if err == nil {
		t.Fatalf("the field sigs[].signer of version %d was applied on a cluster at %d", ru3Item, ru3Version)
	}
	if !strings.Contains(err.Error(), name) {
		t.Fatalf("the refusal %q does not name the item %q: the gate did not judge the field of the array", err, name)
	}

	carried := ru3State(t, ru3Item)
	if err := apply(&carried); err != nil && strings.Contains(err.Error(), name) {
		t.Errorf("at version %d the same body was refused for vocabulary: %v", ru3Item, err)
	}
}

// TestTheGateKeepsTheStampChecksAheadOfIt pins where in applyCommandObserving the gate sits: a
// command carrying an item above the version answers STATE_MOVED when it is stamped below the state
// and a *Diverged when it is stamped above, whatever vocabulary it carries, and only one stamped at
// the state is judged for vocabulary. A gate placed first turns a benign stale entry (a deposed
// leader's) into the feature refusal, and clusterFSM.Apply records a divergence for every refusal
// but STATE_MOVED, so the node would stop on an entry it could have restamped, and the client would
// be told the cluster is unfinalized instead of restamping. Against: the gate before the two stamp
// checks, and a gate after the applier has changed the state (the at-stamp leg applies).
func TestTheGateKeepsTheStampChecksAheadOfIt(t *testing.T) {
	const name = "the value of a setting"
	ru3Vocabulary(t, vocabulary{{Kind: CommandSetSetting, Path: "value"}: {Name: name, Level: ru3Next}})
	body := fsmDoc(fsmStr("key", "stale_reads"), fsmBool("value", true))
	st := ru3State(t, StateLevel)
	before := fsmEncoded(t, st)
	apply := func(base uint64) error {
		_, err := st.applyCommandWith(Command{Version: CommandVersion, Kind: CommandSetSetting, BaseSeq: base, Body: body}, nil, ru3Levels())
		return err
	}

	if err := apply(uint64(st.StateSeq) - 1); err == nil {
		t.Fatal("a command stamped below the state applied")
	} else if refusal := ru3Refusal(t, err); refusal.Code != CodeStateMoved {
		t.Fatalf("a command stamped below the state answered %s (%q), want %s: a stale entry is restamped, not refused for vocabulary", refusal.Code, refusal, CodeStateMoved)
	}

	var diverged *Diverged
	if err := apply(uint64(st.StateSeq) + 1); !errors.As(err, &diverged) {
		t.Fatalf("a command stamped above the state answered %v, want a *Diverged", err)
	}

	if err := apply(uint64(st.StateSeq)); err == nil {
		t.Fatalf("a field of version %d was applied on a state at %d", ru3Next, StateLevel)
	} else if !strings.Contains(err.Error(), name) {
		t.Fatalf("a command stamped at the state was refused with %q, which does not name the item %q", err, name)
	}

	if after := fsmEncoded(t, st); !bytes.Equal(before, after) {
		t.Error("one of the refused commands changed the state")
	}
}

// TestAnApplierRefusesVocabularyAboveItsClusterVersion pins the applier half on its own: an entry a
// newer leader committed without a dry run (the test appends it directly) is refused by the state
// machine, the state it holds is unchanged, and the node records a divergence instead of carrying on
// with a state its log does not explain. Against: a gate only in the dry run of a proposal (the
// entry is applied here, because this path never runs one).
func TestAnApplierRefusesVocabularyAboveItsClusterVersion(t *testing.T) {
	ru3Vocabulary(t, vocabulary{{Kind: CommandSetSetting, Path: "value"}: {Name: "the value of a setting", Level: ru3Next}})
	fsm := divergedFSM(t)
	before := fsm.state.StateSeq
	body := fsmDoc(fsmStr("key", "heartbeat_ms"), fsmI64("value", 900))
	raw := divergedRaw(t, Command{Version: CommandVersion, Kind: CommandSetSetting, BaseSeq: uint64(before), Body: body})

	outcome, ok := fsm.Apply(divergedEntry(11, raw)).(applyOutcome)
	if !ok {
		t.Fatalf("Apply answered %T, not an outcome", fsm.Apply(divergedEntry(11, raw)))
	}
	if outcome.err == nil {
		t.Fatalf("the applier accepted a field of version %d on a state at %d", ru3Next, StateLevel)
	}
	if want := fmt.Sprintf("needs cluster version %d", ru3Next); !strings.Contains(outcome.err.Error(), want) {
		t.Errorf("the applier refused with %q, which does not say %q", outcome.err, want)
	}
	if got := fsm.state.StateSeq; got != before {
		t.Errorf("the refused entry moved the state_seq to %d, want %d", got, before)
	}
	if fsm.diverged.Load() == nil {
		t.Error("the node did not record a divergence for an entry it refused: it would serve a state its log does not explain")
	}
}

// TestAProposalAboveTheClusterVersionNeverReachesTheLog pins the proposal half: the dry run refuses
// before anything is appended, so a newer leader cannot commit vocabulary the cluster does not run,
// whatever built the command. Against: a gate only in the state machine's apply (the entry is
// appended and then refused, which diverges every member that applies it) and a gate after the
// append.
func TestAProposalAboveTheClusterVersionNeverReachesTheLog(t *testing.T) {
	ru3Vocabulary(t, vocabulary{{Kind: CommandSetSetting, Path: "value"}: {Name: "the value of a setting", Level: ru3Next}})
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	waitFor(t, r.IsLeader)
	before := lastLogIndex(t, r)
	body := fsmDoc(fsmStr("key", "heartbeat_ms"), fsmI64("value", 900))
	if _, err := r.propose(CommandSetSetting, body); err == nil {
		t.Fatalf("a command carrying a field of version %d was proposed on a cluster at %d", ru3Next, StateLevel)
	}
	if after := lastLogIndex(t, r); after != before {
		t.Errorf("the refused command reached the log (index %d, was %d), so every member would refuse the entry", after, before)
	}
	if r.IsDiverged() {
		t.Error("a refused proposal diverged the node: the dry run is what keeps it out of the log")
	}
}
