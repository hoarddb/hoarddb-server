package cluster

import (
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// vocabularyItem names one item of the replicated vocabulary: a command kind (Kind alone), a field
// of a kind (Kind and Path), a value a kind accepts (Kind, Path and Value), or a snapshot path (Kind
// 0 and the path the vocabulary golden records, for example "snapshot.members[].witness"). A nested
// command field is written with its row prefix, "self.client_addr" or "sigs[].signer": the form the
// golden in cluster/testdata/state-vocabulary.txt records, so the Phase 3 golden reads these rows.
type vocabularyItem struct {
	Kind  byte
	Path  string
	Value string
}

// vocabulary maps every item of the replicated vocabulary above the first rolling level to the
// version that carries it. Two nodes of one build read the same table from the same bytes, so an
// entry above the cluster version is refused identically by every member.
type vocabulary map[vocabularyItem]Feature

// vocabularyLevels is this build's table: the items above the first rolling level, each with the
// cluster version that carries it. A test replaces it to exercise the gates; the production table
// gains a row in the same commit that bumps the level and adds the item.
var vocabularyLevels = vocabulary{
	{Kind: CommandCreateDatabase, Path: "durability", Value: DurabilityWordBuffered}: FeatureBufferedDurability,
	{Kind: CommandAlterDatabase, Path: "durability"}:                                 FeatureAlterDurability,
	{Path: "snapshot.databases[].durability"}:                                        FeatureBufferedDurability,
	{Path: "snapshot.members[].down_since_epoch"}:                                    FeatureHoldFacts,
	{Path: "snapshot.members[].live_since_epoch"}:                                    FeatureHoldFacts,
}

// requireVocabulary refuses a command that carries an item the state's cluster version does not,
// before the applier runs. It reads the state and the command only, never the build's level or a
// clock, so two members applying one entry at one version refuse identically. It judges the
// command's kind, every field the command carries, by its path, and every string value it accepts; a
// field the command does not carry is not judged.
//
// It is a function of the state rather than a method so the purity scan of fsm_allowlist_test.go,
// which follows receiver-less functions of the package, sees the table it reads.
func requireVocabulary(s *ClusterState, cmd Command) error {
	if len(vocabularyLevels) == 0 {
		// This build ships no row above its own level, so no item of any version it runs can be
		// above it: the gate costs a proposal and an apply nothing, and a build that adds its first row
		// pays for the walk from then on.
		return nil
	}
	version, judged := vocabularyVersion(s, cmd)
	if !judged {
		return nil
	}
	if feature, listed := vocabularyLevels[vocabularyItem{Kind: cmd.Kind}]; listed {
		if err := RequireFeature(version, feature); err != nil {
			return err
		}
	}
	var refusal error
	vocabularyWalk(cmd.Body, func(path string, value bsoncore.Value) {
		if refusal != nil {
			return
		}
		if feature, listed := vocabularyLevels[vocabularyItem{Kind: cmd.Kind, Path: path}]; listed {
			refusal = RequireFeature(version, feature)
			return
		}
		word, isString := value.StringValueOK()
		if !isString {
			return
		}
		if feature, listed := vocabularyLevels[vocabularyItem{Kind: cmd.Kind, Path: path, Value: word}]; listed {
			refusal = RequireFeature(version, feature)
		}
	})
	return refusal
}

// vocabularyVersion is the cluster version a command's vocabulary is judged at: the state's, and for
// BOOTSTRAP the version its own body declares. BOOTSTRAP is the one
// command that sets the version, so judged at the state's 0 it would refuse every field of the
// bootstrapping build's own vocabulary and no build could bootstrap. judged is false for a BOOTSTRAP
// that declares no usable version: its applier refuses the body, and there is nothing to judge.
func vocabularyVersion(s *ClusterState, cmd Command) (uint8, bool) {
	if cmd.Kind != CommandBootstrap {
		return s.ClusterVersion, true
	}
	return declaredClusterVersion(cmd.Body)
}

// declaredClusterVersion reads the cluster_version a BOOTSTRAP body declares.
func declaredClusterVersion(body []byte) (uint8, bool) {
	value, err := bsoncore.Document(body).LookupErr("cluster_version")
	if err != nil || value.Type != bsontype.Int32 {
		return 0, false
	}
	level := value.Int32()
	if level < 1 || level > 255 {
		return 0, false
	}
	return uint8(level), true
}

// vocabularyWalk visits every field the command body carries with the path the vocabulary golden
// records for it: a top-level name ("value"), a field of an embedded document ("self.client_addr")
// and a field of an array of documents ("sigs[].signer"). It descends into embedded documents and
// into arrays of documents and nowhere else, so an item is judged only when the command carries it
// (a walk that stops at an array of documents never judges such an item; a row for a field a command
// may omit must not refuse the command).
func vocabularyWalk(body []byte, visit func(path string, value bsoncore.Value)) {
	walkVocabulary(bsoncore.Document(body), "", visit)
}

// walkVocabulary is vocabularyWalk under prefix, the path of the document it walks, which is "" at
// the top level, "self." under an embedded document and "sigs[]" plus "." under an array of them.
func walkVocabulary(doc bsoncore.Document, prefix string, visit func(path string, value bsoncore.Value)) {
	elems, err := doc.Elements()
	if err != nil {
		return
	}
	for _, elem := range elems {
		path := prefix + elem.Key()
		value := elem.Value()
		visit(path, value)
		switch value.Type {
		case bsontype.EmbeddedDocument:
			walkVocabulary(bsoncore.Document(value.Data), path+".", visit)
		case bsontype.Array:
			rows, err := bsoncore.Document(value.Data).Elements()
			if err != nil {
				return
			}
			for _, row := range rows {
				if value := row.Value(); value.Type == bsontype.EmbeddedDocument {
					walkVocabulary(bsoncore.Document(value.Data), path+"[].", visit)
				}
			}
		}
	}
}
