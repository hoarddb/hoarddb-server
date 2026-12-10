package cluster

import "fmt"

// Feature is one item of the replicated vocabulary a build may write only when the cluster runs a
// version that carries it: a statement clause, a command kind, a field of a command, a value a
// command accepts, or a snapshot path. Name is the noun phrase the refusal opens with; Level is the
// cluster version that carries the item.
type Feature struct {
	Name  string
	Level uint8
}

// The items buffered durability (buffered-durability spec 2) adds at the level that carries it. The
// names open the refusal RequireFeature writes, so each is a noun phrase a developer can read.
var (
	// FeatureBufferedDurability is a create database that names durability: buffered.
	FeatureBufferedDurability = Feature{Name: "durability: buffered", Level: 8}
	// FeatureAlterDurability is an alter database that names durability.
	FeatureAlterDurability = Feature{Name: "alter database durability", Level: 8}
	// FeatureSyncDatabase is the sync_database command, which D2 adds; its name and level are fixed
	// here so the vocabulary golden and the texts carry them once.
	FeatureSyncDatabase = Feature{Name: "sync_database", Level: 8}
)

// RequireFeature returns nil when the cluster version have carries f, and the refusal that names the
// item and the version to finalize to when it does not (cluster-version spec 7.5's baseline
// sentence, release-2 form). A zero Feature is carried by every version: it is how a caller with no feature asks.
// The sentence quotes the two statements an operator runs.
func RequireFeature(have uint8, f Feature) error {
	if f.Level <= have {
		return nil
	}
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(
		"%s needs cluster version %d, and this cluster runs version %d, so it is off. Every member must run a build that supports version %d ('status upgrade' shows which do); then run 'finalize to %d'.",
		f.Name, f.Level, have, f.Level, f.Level)}
}
